from __future__ import annotations

__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
FNML Executor
=============
Evaluates one rml:functionExecution against a source DataFrame and writes
the result into a new column named after the execution id.

Public API
----------
execute_fnml(data, execution, config, in_recursion=False, columns_alias="") -> pd.DataFrame
"""

import pandas as pd

from ..constants import RML_EXECUTION
from ..utils import remove_null_values_from_dataframe

from .model          import FNMLExecution
from .outcomes       import Outcomes
from .registry       import FunctionRegistry
from .param_resolver import resolve_params
from .state          import get_context


def execute_fnml(
    data: pd.DataFrame,
    execution: FNMLExecution,
    config=None,
    in_recursion: bool = False,
    columns_alias: str = "",
) -> pd.DataFrame:
    """
    Execute *execution* against *data* rows and write the result into
    ``data[execution.execution_id]``. The source columns the function reads are
    prefixed by *columns_alias* in *data*, e.g. "parent_" after a join.
    """

    registered = FunctionRegistry.get(execution.function_iri, config)

    # Recursively evaluate any nested function executions first so their
    # results are available as columns in data before resolving parameters.
    for ib in execution.inputs:
        for vb in ib.values:
            if vb.map_type != RML_EXECUTION:
                continue

            nested = vb.nested_execution

            if nested is None:
                raise KeyError(
                    f"Nested execution {vb.map_value!r} was not attached "
                    f"to execution {execution.execution_id!r}."
                )

            data = execute_fnml(
                data,
                nested,
                config,
                in_recursion=True,
                columns_alias=columns_alias,
            )

    params   = resolve_params(data, execution, config, registered.parameters, columns_alias)
    function = registered.function

    # The shared context of a stateful function is read once per execution and
    # handed to the transformation function on every row.
    fixed_params = {}
    if registered.is_stateful:
        fixed_params[registered.context_parameter] = get_context(
            execution.function_iri, config
        )
    outcomes = None
    if registered.outcomes_parameter is not None:
        outcomes = Outcomes(execution.execution_id, execution.function_iri, config)
        fixed_params[registered.outcomes_parameter] = outcomes

    try:
        if registered.vectorized and len(data) == 0:
            # As a function called per row, it is not called when there is no row.
            exec_res = []
        elif registered.vectorized:
            # Called once for all the rows, with a list of values per argument.
            exec_res = function(**{k: list(v) for k, v in params.items()}, **fixed_params)
            if not isinstance(exec_res, (list, tuple)) or len(exec_res) != len(data):
                raise TypeError(
                    f"The vectorized function '{execution.function_iri}' must return a "
                    f"list of {len(data)} result(s), one per row, but returned "
                    f"{type(exec_res).__name__}"
                    f"{f' of {len(exec_res)}' if isinstance(exec_res, (list, tuple)) else ''}."
                )
            exec_res = list(exec_res)
        else:
            exec_res = []
            for i in range(len(data)):
                row_params = {k: v[i] for k, v in params.items()}
                row_params.update(fixed_params)
                exec_res.append(function(**row_params))
    finally:
        # What the function reported, also when it failed (e.g. a value it was
        # told to abort the run on).
        if outcomes is not None:
            outcomes.flush()

    data[execution.execution_id] = exec_res

    data = remove_null_values_from_dataframe(
        data, config, execution.execution_id, column=execution.execution_id
    )

    if not in_recursion:
        # explode list results only at the outermost call
        data = data.explode(execution.execution_id)

    return data
