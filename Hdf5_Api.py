import numpy as np
import pandas as pd
import time,os
from tables import table
from tables.table import Column

# from vaex import column
from . import hdf5info as hinfo
from .log1 import LOG


logging=LOG()
intnan=-9223372036854775808  #11111111111111111....
floatnan=np.nan

class Hdf5Api:
    def __init__(self,fname,mode='a',hdf5_lib='tables',filter=None,encoding='gbk'):
        if mode=='w':
            if os.path.isfile(fname):
                os.remove(fname)
        elif mode=='r':
            if not os.path.isfile(fname):
                raise Exception(f'file {fname} does not exist')
        self.fname=fname
        self.encoding=encoding
        # self.encoding_func=np.frompyfunc(lambda x:str(x).encode(encoding),1,1)
        # self.decoding_func=np.frompyfunc(lambda x:x.decode(encoding),1,1)
        self.hdf5_lib=hdf5_lib
        if hdf5_lib=='h5py':
            import h5py as h5
            self.f=h5.File(fname,mode)
            self.append_df=self.append_df_h5
        elif hdf5_lib=='tables':
            import tables as tb
            self.f=tb.open_file(fname,mode)
            self.tablename_list=[str(table).split()[0].replace('/','') for table in self.f.root]
            self.append_df=self.append_df_tables
            self.read_rows=self.read_rows_tables
                # self.filter=tb.Filters(1,'blosc')
        elif hdf5_lib=='vaex':
            self.read_rows=self.read_rows_vaex
            self.hdf5_lib='vaex'
            self.f=None
            if os.path.isfile(self.fname):
                import tables as tb
                f=tb.open_file(fname,'r')
                tname_list=[str(table).split()[0].replace('/','') for table in f.root]
                f.close()
            else:
                tname_list=[]
            self.vaex_dict={}
            self.tablename_list=tname_list

    def close(self):
        if self.f is not None:
            self.f.close()

    def get_table_name_list(self):
        return self.tablename_list

    def read_rows_vaex(self,tablename,where=None,column_list=None):
        df= self.vaex_dict.get(tablename)
        if df is None:
            try:
                if  tablename  in self.tablename_list:
                    import vaex
                    df=vaex.open(self.fname,group=tablename,columns=column_list)
                    if df is None:
                        return
                    self.vaex_dict[tablename]=df
            except:
                return 
        if df is None:
            return
        t0=time.time()        
        if where is not  None:
            df=df[df[where]]
        t1=time.time()
        ret_df=df.to_pandas_df()
        t2=time.time()
        print(t1-t0,t2-t1)
        return ret_df

    def read_rows_tables(self,tablename,where=None,column_list=None):
        t1=time.time()
        if tablename not in self.tablename_list:
            return
        try:
            b=self.f.get_node(f'/{tablename}/columns')
        except:
            return 
        tmp_dict={}

        for col_data in b:
            col_name=col_data._v_name
            if column_list is not None and col_name not in column_list:
                continue
            ret=col_data['data'].read()
            if 'S' in str(ret.dtype):
                ret=np.char.decode(ret,self.encoding)
            tmp_dict[col_name]=ret
        ret_df=pd.DataFrame(tmp_dict,copy=False)
        if where is not  None:
            ret_df=ret_df.query(where)
        t2=time.time()
        # print(t2-t1)
        return ret_df

    def get_table(self,tablename):
        if '/'+tablename in self.f:
            b=self.f.get_node('/',tablename) #
            return b
        else:
            return 

    def append_df_tables(self,df,tablename,struct_name=None,expectedrows=None):
        if struct_name is None:
            struct_name=tablename
        table_dtype=hinfo.dtype_dict.get(struct_name)
        if table_dtype is None:
            type_list=[]
            for col in df.columns:
                if df[col].dtype ==object:
                    type_list.append((col,'S100'))
                elif 'int' in str(df[col].dtype):
                    type_list.append((col,df[col].dtype))
                elif 'date' in str(df[col].dtype):
                    type_list.append((col,np.int64)) 
                else:
                    type_list.append((col,np.float32))
            table_dtype=np.dtype(type_list)
        if '/'+tablename not in self.f:
            table=self.f.create_group('/',tablename)
            table=self.f.create_group(table,'columns')
        else:
            table=self.f.get_node(f'/{tablename}/columns')
        df_len=len(df)
        if expectedrows is None:
            expectedrows=df_len
        start_time=time.time_ns()
        timestamp=time.time_ns()
        for col,stype in table_dtype.fields.items():
            stype=stype[0]
            col_path=f'/{tablename}/columns/{col}'
            if col in df.columns or col in df.index.names:
                if col in df.columns:
                    col_values=df[col]
                else:
                    col_values=pd.Series(df.index.get_level_values(col)) 
                try:
                    if 'S' in str(stype):
                        if 'S' not in str(col_values.dtype):
                            a=np.char.encode(col_values.fillna('').values.astype(str),self.encoding).astype(stype)
                    else:
                        a=col_values.values.astype(stype)
                except:
                    logging.error()
                    try:
                        if 'float' in str(stype):
                            a=col_values.fillna(floatnan).values.astype(stype)
                        if 'int' in str(stype):
                            a=col_values.fillna(intnan).values.astype(stype)
                    except:
                        if 'float' in str(stype):
                            a=np.full(df_len,floatnan)
                        elif 'int' in str(stype):
                            a=np.full(df_len,intnan)
                        elif 'S' in str(stype):
                            a=np.full(df_len,'')
                        elif col_values.dtype!=object:
                            logging.error(col+tablename+self.fname)
            else:
                if col=='UpdateTime':
                    a=np.full(df_len,timestamp)
                elif 'float' in str(stype):
                    a=np.full(df_len,floatnan)
                elif 'int' in str(stype):
                    a=np.full(df_len,intnan)
                elif 'S' in str(stype):
                    a=np.full(df_len,'')
            if col_path not in self.f:
                col_group=self.f.create_group(table,col)
                col_data=self.f.create_earray(col_group,'data',obj=a,expectedrows=expectedrows)
            else:
                col_data=self.f.get_node(col_path+'/data')
                col_data.append(a) 
        self.f.flush()
        if tablename not in self.tablename_list:
            self.tablename_list.append(tablename)
        return start_time

    def write_into_h5(self,res_dict):
        for table_name,dflist in res_dict.items():
            if not dflist:
                continue
            if type(dflist) is list:
                tmp_df=pd.concat(dflist,sort=False)
            else:
                tmp_df=dflist
            try:
                self.append_df(tmp_df,table_name)
            except:
                print(tmp_df)
                logging.error(table_name,self.fname)

    def append_df_h5(self,df,tablename,struct_name=None):
        if df is None:
            return
        if struct_name is None:
            struct_name=tablename
        table_dtype=hinfo.dtype_dict.get(struct_name)
        if table_dtype is None:
            type_list=[]
            for col in df.columns:
                if col_values.dtype ==object:
                    type_list.append((col,'S100'))
                elif 'int' in str(col_values.dtype):
                    type_list.append((col,col_values.dtype))
                elif 'date' in str(col_values.dtype):
                    type_list.append((col,np.int64))
                else:
                    type_list.append((col,np.float32)) 
                
            table_dtype=np.dtype(type_list)
            
        if tablename in self.f:
            table=self.f[tablename]
        else:
            table=self.f.create_group(f'/{tablename}/columns')
        
        df_len=len(df)
        timestamp=time.time_ns()
        for col,stype in table_dtype.fields.items():
            stype=stype[0]
            col_path=f'/{tablename}/{col}'
            if col_path not in self.f:
                col_group=table.create_group(col)
                col_data=col_group.create_dataset('data',(df_len,) ,maxshape=(None,),dtype=stype)
            else:
                col_data=self.f.get_node(col_path+'/data')
                col_data.resize((df_len+col_data.shape[0],)) 
            if col in df.columns or col in df.index.names:
                if col in df.columns:
                    col_values=df[col]
                else:
                    col_values=pd.Series(df.index.get_level_values(col))
                try:
                    if 'S' in str(stype):
                        if 'S' not in str(col_values.dtype):
                            a=np.char.encode(col_values.fillna('').values.astype(str),self.encoding).astype(stype)
                        else:
                            a=col_data.values
                        col_data[-df_len:]=a
                    else:
                        col_data[-df_len:]=col_values.values #.astype(stype[0])
                except:
                    logging.error()
                    try:
                        if 'float' in str(stype):
                            col_data[-df_len:]=col_values.fillna(floatnan).values 
                    except:
                        if 'float' in str(stype):
                            col_data[-df_len:]=floatnan
                        elif 'S' in str(stype):
                            col_data[-df_len:]=''
                        elif col_values.dtype!=object:
                            logging.error(col+tablename+self.fname)
            else:
                if 'float' in str(stype):
                    col_data[-df_len:]=floatnan
                elif 'S' in str(stype):
                    col_data[-df_len:]=''
        self.f.flush()
        if tablename not in self.tablename_list:
            self.tablename_list.append(tablename)
        return timestamp

data_cache={}
def read_data(filename,tablename,where=None,cache=False):
    df=None
    if cache:
        global data_cache
        if (filename,tablename) in data_cache:
            df=data_cache.get((filename,tablename))
    if df is None:
        hdf_operator = Hdf5Api(filename, mode='r')
        try:
            df = hdf_operator.read_rows(tablename)
        except:
            logging.error()
        finally:
            hdf_operator.close()
        if cache:
            data_cache[(filename,tablename)]=df
    if where is not None:
        sub_df=df.query(where)
    else:
        sub_df=df
    return sub_df
