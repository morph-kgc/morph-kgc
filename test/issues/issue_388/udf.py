@udf(
    fun_id='http://example.com/function/concat',
    prefix='http://example.com/function/prefix',
    name='http://example.com/function/name')
def concat(prefix, name):
    return prefix + name
