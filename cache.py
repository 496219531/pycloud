
# -*- coding: utf-8 -*-

from functools import wraps
import pickle,json
import pandas as pd
import inspect
import numpy as np

from typing import Optional

client = None

func_info_dict={}
inner_cache_enable=True
redis_time=3600*48
encode_format=None

def _decode_(a):
    return a

def _encode_(a):
    return a

def _decode_pickle(data):
    return pickle.loads(data)

def _encode_pickle(data):
    return pickle.dumps(data)

def _decode_json(data):
    return json.loads(data)

def _encode_json(data):
    return json.dumps(data)


def init_redis(cache_host,cache_port,format=None):
    global client,encode_format,_encode_,_decode_
    encode_format=format
    if format == 'json':
        _encode_=_encode_json
        _decode_=_decode_json
    elif format == 'pickle':
        _encode_=_encode_pickle
        _decode_=_decode_pickle
    import redis
    client = redis.Redis(host=cache_host, port=cache_port)

class KeyController:

    @classmethod
    def get_prefix(clz, namespace, sub_namespace=None, sub_key=None):
        """
            decorator中调用时args包含方法名称
            args (<app.portfolio.allocation_service.Service object at 0x106c8b3d0>, 427)
        """
        if sub_namespace is None:
            return f'pm_svr:{namespace}'  #危险
        elif sub_key is None:
            return f'pm_svr:{namespace}:{sub_namespace}'
        else:
            return f'pm_svr:{namespace}:{sub_namespace}:{sub_key}'

    @classmethod
    def get_keys_in_namespace(clz, namespace, sub_namespace=None, sub_key=None):
        prefix = KeyController.get_prefix(namespace, sub_namespace,sub_key)
        keys = client.keys(f'{prefix}:*')
        return keys

    @classmethod
    def delete_keys_in_namespace(clz, namespace, sub_namespace, sub_key):
        keys = KeyController.get_keys_in_namespace(namespace, sub_namespace, sub_key)
        if keys:
            client.delete(*keys)
            # print(f'delete_keys_in_namespace: {keys}')


def get_redis_client():
    return client

def set_cache(ret,func,namespace,sub_namespace,args=None,kwargs=None,expire=None):
    if ret is not None:
        cache_key=_get_redis_key(func, namespace, sub_namespace, args, kwargs)
        # cache 非空DF
        if not isinstance(ret, pd.DataFrame):
            client.set(cache_key, _encode_(ret), expire or get_redis_time())
        # elif ret.shape[0] > 0:
        client.set(cache_key, _encode_(ret), expire or get_redis_time())

def delete_cache(func,namespace,sub_namespace,args=None,kwargs=None,expire=None):
    cache_key = _get_redis_key(func, namespace, sub_namespace, args, kwargs)
    client.delete(cache_key)

def get_redis_time():
    return redis_time


def _get_redis_key(func, namespace, sub_namespace=None, args=None, kwargs=None):
    if kwargs is None:
        kwargs={}
    if args is None:
        args=tuple()
    qualname=func.__qualname__
    tmp=inspect.getfullargspec(func)
    arg_name_list=tmp.args
    defaults=tmp.defaults
    if qualname!=func.__name__: #类的方法
        if args:
            args=args[1:]
        arg_name_list=arg_name_list[1:]
    if not arg_name_list :
        arg_arr=np.full(len(args)+len(kwargs),None)
        arg_arr[:len(args)]=args
        arg_arr[len(args):]=list(kwargs.values())
        if sub_namespace is not None:
            if sub_namespace in kwargs:
                sub_value=kwargs[sub_namespace]
            elif args:
                sub_value=args[0]
            else:
                sub_value=None
    else:
        arg_arr=np.full(len(arg_name_list),None)
        if defaults is not None:
            arg_arr[-len(defaults):]=defaults
        if args:
            arg_arr[:len(args)]=args
        if kwargs:
            for k,v in kwargs.items():
                arg_arr[arg_name_list.index(k)]=v
        if sub_namespace is not None:
            if sub_namespace in arg_name_list:
                sub_value=arg_arr[arg_name_list.index(sub_namespace)]
            else:
                sub_value=None
    prefix = KeyController.get_prefix(namespace, sub_namespace, sub_value)
    return f"{prefix}:{qualname}:{arg_arr.tolist()}"


def svc_cache(
    expire: int = None,
    namespace: Optional[str] = None,
    sub_namespace: Optional[str] = None
):
    """
    cache all function
    :param namespace:
    :param expire:
    :return:
    """

    def wrapper(func):
        @wraps(func)
        def inner(*args, **kwargs):
            # 全程无缓存
            if not inner_cache_enable:
                return func(*args, **kwargs)
            cache_key = _get_redis_key(func, namespace, sub_namespace, args=args, kwargs=kwargs)
            ret = client.get(cache_key)
            if ret is not None:
                # print('hit: ', cache_key)
                return _decode_(ret)

            ret = func(*args, **kwargs)  # 刷新或首次计算
            if ret is not None:
                # cache 非空DF
                if not isinstance(ret, pd.DataFrame):
                    client.set(cache_key, _encode_(ret), expire or get_redis_time())
                elif ret.shape[0] > 0:
                    client.set(cache_key, _encode_(ret), expire or get_redis_time())

            return ret
        return inner
    return wrapper
