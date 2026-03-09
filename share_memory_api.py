from multiprocessing.sharedctypes import RawArray  # 当前内部内嵌的数组会变成公共数据供进程间通讯,其他变量直接进程间传递即可
from collections import OrderedDict
import numpy as np,pandas as pd
import datetime as dt
import copy


def iter_encode(obj,read_only=True): #替换掉所有array和df
    if isinstance(obj,(tuple,list,set)):
        sub_list=[]
        for sub_obj in obj: 
            sub_obj=iter_encode(sub_obj,read_only=read_only)
            sub_list.append(sub_obj)
        return type(obj)(sub_list)
  
    elif isinstance(obj,dict):
        new_dict=type(obj)() #浅拷贝 ,保证容器类型严格一致,orderdict,deafaultdict
        for k,sub_obj in obj.items(): 
            sub_obj=iter_encode(sub_obj,read_only=read_only)  
            new_dict[k]=sub_obj  
        return new_dict
    
    elif isinstance(obj,pd.DataFrame):
        ret_dict=OrderedDict()

        for i, name in enumerate(obj.index.names):
            name=f'__index__{i}'
            v=obj.index.get_level_values(i)
            ret_dict[name]=encode_array(v.values)

        for k,v in obj.items():
            ret_dict[k]=encode_array(v.values)
        ret= {'__df__':ret_dict,'column_names':obj.columns.names,'index_names':obj.index.names,'read_only':read_only}
    elif isinstance(obj,pd.Series):
        ret_dict=OrderedDict()
        for i, name in enumerate(obj.index.names):
            
            name=f'__index__{i}'
            v=obj.index.get_level_values(i)
            ret_dict[name]=encode_array(v.values)

        ret_dict[obj.name]=encode_array(obj.values)
        ret= {'__se__':ret_dict,'name':obj.name,'index_names':obj.index.names,'read_only':read_only}
    elif isinstance(obj,np.ndarray):
        ret= {'__arr__':encode_array(obj.reshape(-1)),'shape':obj.shape,'read_only':read_only}  #多维数组先变1维 
    else:
        ret=obj
    return ret

def encode_array(v): #只是1维
    dtype=v.dtype
    if v.dtype.char=='O': 
        return (v,dtype.str,dtype.char)
    tmp=RawArray('b',v.nbytes)  #用Array的read_only 好像没用,因为放进数组里或者dataframe里的数据是没有锁的.所以需要加锁自己加....
    tmp_array=np.frombuffer(tmp,dtype)
    np.copyto(tmp_array,v)
    return (tmp,dtype.str,dtype.char) 

def decode_array(v): #
    vdata,vtype_str,vtype_char=v
    if vtype_char=='O':
        return vdata
    ret= np.frombuffer(vdata,vtype_str) 
    return ret

def iter_decode(obj):
    if isinstance(obj,(tuple,list,set)):
        sub_list=[]
        for sub_obj in obj: 
            sub_obj=iter_decode(sub_obj)
            sub_list.append(sub_obj)
        return type(obj)(sub_list)
    elif isinstance(obj,dict):
        if  '__df__' in obj:
            scr_dict=obj['__df__']
            ret_dict=OrderedDict()
            index_names=obj['index_names']
            for k,v in scr_dict.items():
                ret_dict[k]=decode_array(v)
            df=pd.DataFrame(ret_dict,copy=False)
            df.set_index(df.columns[:len(index_names)].tolist(),inplace=True)
            df.index.names=index_names
            df.columns.names=obj['column_names']
            if obj.get('read_only'):
                for k,v in df.items():
                    v.values.setflags(write=False)
            return df
        elif '__se__' in obj:
            scr_dict=obj['__se__']
            ret_dict=OrderedDict()
            index_names=obj['index_names']
            for k,v in scr_dict.items():
                ret_dict[k]=decode_array(v)
            df=pd.DataFrame(ret_dict,copy=False)
            df.set_index(df.columns[:len(index_names)].tolist(),inplace=True)
            df.index.names=index_names
            ret=df[obj['name']]
            if obj.get('read_only'):
                ret.values.setflags(write=False)
            return ret
                
        elif  '__arr__' in obj:
            v=decode_array(obj['__arr__'])
            v=v.reshape(obj['shape'])
            if obj.get('read_only'):
                v.setflags(write=False)
            return v
        else:
            new_dict=type(obj)() 
            for k,sub_obj in obj.items(): 
                sub_obj=iter_decode(sub_obj)  
                new_dict[k]=sub_obj  
            return new_dict
    else:
        return obj

    
def encode(obj,read_only=True):
    return iter_encode(obj,read_only=read_only)

def decode(obj):
    return iter_decode(obj)

# from time import time,sleep
# import sys

# def tmp_func(y):
#     # print('func1',psutil.Process(os.getpid()).memory_info())
#     y=decode(y)
#     # y.loc[:,'abc']+=100
#     sleep(10)
#     # print('step 6',psutil.Process(os.getpid()).memory_info())
#     while 1:
#         sleep(2)
#         print(y.iloc[0])
#         # for k,v in globals().items():
#         #     print(k,sys.getsizeof(v))
#         # for k,v in locals().items():
#         #     print(k,sys.getsizeof(v))
#         # gc.collect()
#         # print(gc.garbage)

# def tmp_func2(y):
#     # print('func2:',psutil.Process(os.getpid()).memory_info(),os.getpid())
#     y=decode(y)
#     sleep(1)
#     # print('step 6:',psutil.Process(os.getpid()).memory_info(),os.getpid())
#     # y=y['abc']
#     # for i in range(10)
#         # y['abc']+=1
#         # y['bcd']+=2
#         # y['e'][0]='113'
#         # for i in range(100000000):
#     y.loc[0,'abc']+=1
#     y.loc[0,'bcd']+=2
#     y.loc[0,'e']='123'
#     y.loc[0,'dt']=pd.to_datetime('2020-1-1')
#         # gc.collect()
#         # print(sys.getsizeof(y))

# def tmp_func3(y):
#     while 1:
#         sleep(1)
#         tmp_func2(y)

# if __name__=='__main__':
#     from multiprocessing import Process,set_start_method
#     # set_start_method('spawn')
   
#     # gc.set_debug(gc.DEBUG_STATS)    
  
#     d={'abc':range(10000),'bcd':range(2,10002),'e':'12B'}
#     df=pd.DataFrame(d)
#     df.set_index('abc',inplace=True)

#     df['abc']=df.index.values
#     df['dt']=df.abc.astype('<M8[ns]',copy=False)

#     # df.index=df.index.values
#     # b=bcd=abc=None
#     df=encode(df,read_only=False)
#     # print('func0:',psutil.Process(os.getpid()).memory_info(),os.getpid())
#     # df.loc[:,'e']='13b'
#     # df.set_index('abc',inplace=True)
#     # df['abc']=df.index.values
#     # df['dt']=df.abc.astype('<M8[ns]')
#     # df=encode_to_dict(df,read_only=False)
#     # b=None
#     # print(gc.get_referents(a))
#     # sleep(100)
#     # df['abc'][:]=range(100000000)
#     # gc.collect()
#     p=Process(target=tmp_func,args=(df,))
#     p.start()
#     p1=Process(target=tmp_func3,args=(df,))
#     p1.start()
    
#     p.join()
#     p1.join()
#     print('哈哈')

    

