from collections import OrderedDict
import pickle,json
import numpy as np,pandas as pd
import zlib
import base64
import datetime as dt
import copy
import io


def iter_encode(obj): #替换掉所有array和df
    if isinstance(obj,(tuple,list,set)):
        sub_list=[]
        for sub_obj in obj: 
            sub_obj=iter_encode(sub_obj)
            sub_list.append(sub_obj)
        return type(obj)(sub_list)
    elif isinstance(obj,dict):
        new_dict=type(obj)() #浅拷贝 ,保证容器类型严格一致,orderdict,deafaultdict
        for k,sub_obj in obj.items(): 
            sub_obj=iter_encode(sub_obj)  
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
        ret= {'__df__':ret_dict,'column_names':obj.columns.names,'index_names':obj.index.names}
    elif isinstance(obj,pd.Series):
        ret_dict=OrderedDict()
        for i, name in enumerate(obj.index.names):
            name=f'__index__{i}'
            v=obj.index.get_level_values(i)
            ret_dict[name]=encode_array(v.values)

        ret_dict[obj.name]=encode_array(obj.values)
        ret= {'__se__':ret_dict,'name':obj.name,'index_names':obj.index.names}
    elif isinstance(obj,np.ndarray):
        ret= {'__arr__':encode_array(obj.reshape(-1)),'shape':obj.shape}
    elif isinstance(obj,pd.Timestamp):     #拦截pandas的特殊类型,有变类型
        ret=obj.to_pydatetime()
    elif isinstance(obj,pd.Timedelta):     #拦截pandas的特殊类型,有变类型
        ret=obj.to_pytimedelta() 
    else:
        ret=obj
    return ret

def encode_array(v):
    if v.dtype.char=='O': 
        tmp_list=[]
        for obj in v:
            if isinstance(obj,pd.Timestamp):   #拦截pandas的特殊类型,有变类型
                obj=obj.to_pydatetime()
            elif isinstance(obj,pd.Timedelta):
                obj=obj.to_pytimedelta() 
            tmp_list.append(obj)
        # tmp=pickle.dumps(tmp_list)  #向后兼容
        v=np.array(tmp_list)
        return (v,v.dtype.str,'O')
    else:
        return (v.tobytes(),v.dtype.str,v.dtype.char)

def decode_array(v):
    vdata,vtype_str,vtype_char=v
    if vtype_char=='O':
        # tmp_list=pickle.loads(vdata)
        # return np.array(tmp_list)
        return vdata
    else:
        return np.frombuffer(bytearray(vdata),vtype_str)

def iter_decode(obj):
    if isinstance(obj,(tuple,list,set)):
        sub_list=[]
        for sub_obj in obj: 
            sub_obj=iter_decode(sub_obj)
            sub_list.append(sub_obj)
        return type(obj)(sub_list)
    elif isinstance(obj,dict):
        if '__df__' in obj:
            scr_dict=obj['__df__']
            ret_dict=OrderedDict()
            index_names=obj['index_names']
            for k,v in scr_dict.items():
                ret_dict[k]=decode_array(v)
                
            df=pd.DataFrame(ret_dict,copy=False)
            df.set_index(df.columns[:len(index_names)].tolist(),inplace=True)
            df.index.names=index_names
            if len(obj['column_names'])>1:
                df.columns=pd.MultiIndex.from_tuples(df.columns,names=obj['column_names'])
            else:
                df.columns.names=obj['column_names']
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
            return df[obj['name']]
        elif '__arr__' in obj:
            v=obj['__arr__']
            v=decode_array(v)
            v=v.reshape(obj['shape'])
            return v
        else:
            new_dict=type(obj)() #浅拷贝 ,保证容器类型严格一致,orderdict,deafaultdict
            for k,sub_obj in obj.items(): 
                sub_obj=iter_decode(sub_obj)  
                new_dict[k]=sub_obj  
            return new_dict
    else:
        return obj

def pycloud_json_decoder(obj):
    if isinstance(obj, dict) and '__df__' in obj:
        data = obj['__df__']
        index_names=obj['index_names']
        column_names=obj['column_names']
        columns=obj['columns']
        date_key_list=obj.get('date_key_list')
        df=pd.read_json(data,orient='values')
        if df.shape[0]==0:
            df=pd.DataFrame(columns=range(len(columns)+len(index_names)))
        if date_key_list is not None:
            for k in date_key_list:
                try:
                    df.iloc[:,k]=pd.to_datetime(df.iloc[:,k])
                except:
                    pass

        df.set_index(list(df.columns[:len(index_names)]),inplace=True)
        df.index.names=index_names
        df.columns.names=column_names
        df.columns=columns
        return df

    elif isinstance(obj, dict) and '__arr__' in obj:
        data = obj['__arr__']
        date_key_list=obj.get('date_key_list')
        df=pd.read_json(data,orient='values')
        if df.shape[0]==0:
            return df.values
        if date_key_list is not None:
            for k in date_key_list:
                try:
                    df.iloc[:,k]=pd.to_datetime(df.iloc[:,k])
                except:
                    pass
        return df.values

    elif isinstance(obj, dict) and '__se__' in obj:
        data = obj['__se__']
        index_names=obj['index_names']
        name=obj['name']
        date_key_list=obj.get('date_key_list')
        df=pd.read_json(data,orient='values')
        if df.shape[0]==0:
            df=pd.DataFrame(columns=range(1+len(index_names)))
        if date_key_list is not None:
            for k in date_key_list:
                try:
                    df.iloc[:,k]=pd.to_datetime(df.iloc[:,k])
                except:
                    pass
        df.set_index(list(df.columns[:-1]),inplace=True)
        df.index.names=index_names
        series=df.iloc[:,0]
        series.name=name
        return series

    elif isinstance(obj, dict) and '__dt__' in obj:
        data=obj['__dt__']
        try:
            data=pd.to_datetime(data)
        except:
            pass
        return data

    elif isinstance(obj, dict) and '__bytes__' in obj:
        data=obj['__bytes__']
        try:
            data=data.encode(encoding='utf-8')
            data=base64.b64decode(data)
        except:
            pass
        return data
    
    elif isinstance(obj, dict) and '__set__' in obj:
        data=obj['__set__']
        try:
            data=set(data)
        except:
            pass
        return data
    
    elif isinstance(obj, dict) and '__tuple__' in obj:
        data=obj['__tuple__']
        try:
            data=tuple(data)
        except:
            pass
        return data
    return obj  

class PyCloudJsonEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj,dt.date) or isinstance(obj,dt.datetime) or isinstance(obj,pd.Timestamp):
            return {'__dt__':str(obj)}
        elif isinstance(obj,np.ndarray):
            obj=pd.DataFrame(obj,copy=False)
            date_key_list=[]
            if len(obj)>0:
                for i,k in enumerate(obj.columns):
                    a=obj.iloc[0,i]
                    if isinstance(a,pd.Timedelta) or isinstance(a,dt.date):
                        date_key_list.append(i)
                        obj.iloc[:,i]=obj.iloc[:,i].astype(str)
            d={'__arr__':obj.to_json(orient='values')}
            if date_key_list:
                d['date_key_list']=date_key_list
            return d 

        elif isinstance(obj, pd.DataFrame):
            obj=obj.copy()
            date_key_list=[]
            index_names=list(obj.index.names)
            column_names=list(obj.columns.names)
            columns=list(obj.columns)
            obj.index.names=[f'__index{i}__' for i in range(len(index_names))]
            obj=obj.reset_index()
            if len(obj)>0:
                for i,k in enumerate(obj.columns):
                    a=obj.iloc[0,i]
                    if isinstance(a,pd.Timedelta) or isinstance(a,dt.date):
                        date_key_list.append(i)
                        obj.iloc[:,i]=obj.iloc[:,i].astype(str)
            d={'__df__':obj.to_json(orient='values'),'index_names':index_names,'columns':columns,'column_names':column_names}
            if date_key_list:
                d['date_key_list']=date_key_list
            return d 
        elif isinstance(obj,pd.Series):
            obj=obj.copy()
            date_key_list=[]
            index_names=list(obj.index.names[:] )
            name=obj.name
            obj.index.names=[f'__index{i}__' for i in range(len(index_names))]
            obj=obj.reset_index()
            if len(obj)>0:
                for i,k in enumerate(obj.columns):
                    a=obj.iloc[0,i]
                    if isinstance(a,pd.Timedelta) or isinstance(a,dt.date):
                        date_key_list.append(i)
                        obj.iloc[:,i]=obj.iloc[:,i].astype(str) 
            d= {'__se__':obj.to_json(orient='values'),'index_names':index_names,'name':name}
            if date_key_list:
                d['date_key_list']=date_key_list
            return d
        elif isinstance(obj,bytes):
            a=base64.b64encode(obj)
            a_str=str(a,'utf-8')
            d={'__bytes__':a_str}
            return d
        elif isinstance(obj,np.int64) or isinstance(obj,np.int32):
            return str(obj)
        elif isinstance(obj,set):
            return {'__set__':list(obj)}
        elif isinstance(obj,tuple):
            return {'__tuple__':list(obj)}
        return super().default(obj)


class Serializer:
    def __init__(self):
        pass

    def dump(self,obj,file,type='pickle1',compress=False):
        if compress :
            f = io.BytesIO()
            file.write(b'__cp__')
        else:
            f = file

        if type=='json':
            f.write(b'__json__')
            f.write(json.dumps(obj,cls=PyCloudJsonEncoder).encode('utf-8'))
        elif type=='pickle1':
            f.write(b'__pickle1__')
            pickle.dump(iter_encode(obj),f)
        else:
            f.write(b'__pickle__')
            pickle.dump(obj,f)

        if compress:
            ret=zlib.compress(f.getvalue(),zlib.Z_BEST_SPEED)
            file.write(ret)

    def load(self,f,only_msg=True): # 吧
        head=f.read(6)
        if head==b'__cp__':
            f=io.BytesIO(zlib.decompress(f.read()))
            head=f.read(20)
        else:
            f.seek(0)
            head=f.read(20)
            
        if head[:8]==b'__json__':
            f.seek(8)
            msg=json.loads(f.read().decode('utf8'), object_hook=pycloud_json_decoder)
            stype='json'
        elif head[:11]==b'__pickle1__': 
            f.seek(11)
            msg=iter_decode(pickle.load(f))
            stype='pickle1'
        elif head[:10]==b'__pickle__':
            f.seek(10)
            msg=pickle.load(f)
            stype='pickle'
        else:  #pickle 兜底
            f.seek(0)
            msg=pickle.load(f)
            stype='pickle'

        if only_msg:
            return msg
        else:
            return msg,stype  #如果是服务端,他在回答时,要知道请求的消息序列化格式,然后以相同的格式回答
    
    def dumps(self,obj,type='pickle1',compress=False):
        f = io.BytesIO()
        self.dump(obj,f,type=type,compress=compress) 
        res = f.getvalue()
        assert isinstance(res, bytes)
        return res

    def loads(self,obj,only_msg=True):
        f = io.BytesIO(obj)        
        return self.load(f,only_msg)

if __name__=='__main__':
    serializer=Serializer()
    # d={'abc':range(100),'bcd':range(2,102),'e':'12B'}
    # df=pd.DataFrame(d)
    # df.set_index('abc',inplace=True)
    
    # df['abc']=df.index.values
    # df['bcd']=df['bcd']*3.0
    # df['dt']=df.abc.astype('<M8[ns]')
    # a=serializer.dumps({'a':df},'pickle1')
    # with open('aa.txt','wb') as f:
    #     f.write(a)
    
    # with open('aa.txt','rb') as f:
    #     a=f.read()
    # b=serializer.loads(a)
    # print(a,b)
    import time
    d={'abc':range(10000),'bcd':range(2,10002),'e':'12B'}
    df=pd.DataFrame(d)
    df.set_index('abc',inplace=True)

    df['abc']=df.index.values
    df['dt']=df.abc.astype('<M8[ns]',copy=False)

    # aa=serializer.dumps(('aaa',df),'json')
    # aaa=serializer.loads(aa)
    t0=time.time()
    for i in range(100):
        pass
        aa=serializer.dumps(df,'json')
        aaa=serializer.loads(aa)
    t1=time.time()


    t2=time.time()

    for i in range(100):
        pass
        aa=serializer.dumps(df,'pickle')
        aaa=serializer.loads(aa)

    t3=time.time()
    for i in range(100):
        pass
        aa=serializer.dumps(df,'pickle1')
        aaa=serializer.loads(aa)

    t4=time.time()
    # print(aaa)
    print(t1-t0,t2-t1,t3-t2,t4-t3)