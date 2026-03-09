###########-*- coding: UTF-8 -*-
import time
from sqlalchemy import create_engine
import sqlalchemy as sa
from sqlalchemy.exc import DisconnectionError,ResourceClosedError,ProgrammingError,OperationalError
import pandas as pd

from .log1 import LOG
import uuid
import os,sys
import tempfile
from io import StringIO
from .cacheHelper import cachehelper
temp_path=tempfile.gettempdir()


'''
是否启用BCP导入功能，
True:启用，数据插入采用BCP方式
False:不启用，数据插入采用df.to_sql 方式
'''
from math import isnan

def delete_all_tmp_file(extenmark='tmpcsv'):
    marklen=len(extenmark)+1
    mark='.{}'.format(extenmark)
    for f in os.listdir(temp_path):
        if len(f)>marklen and f[-marklen:]==mark:
            try:
                print('delete ',f)
                os.remove(temp_path+'/'+f)
            except:
                print('failure in deleting file {}'.format(f))

class CSV_Iteration:
    def __init__(self, csv_iter,handle_func,after_func):  # 迭代起始、终止位
        self.__csv_iter=csv_iter
        self.__handle_func=handle_func
        self.__after_func=after_func

    def __iter__(self):     # 返回自身的迭代器
        return self

    def __next__(self): 
        try:    # 返回下一个元素
            df=self.__csv_iter.__next__()
            return self.__handle_func(df) 
        except StopIteration :
            print('remove csv')
            self.__after_func()
            raise (StopIteration)
        except:
            log=LOG()
            log.error()
            if hasattr(self.__csv_iter,'close'):
                self.__csv_iter.close()
            raise (StopIteration) 

class DataApiParams:
    def __init__(self,data_api_ip,data_api_port,data_api_user,data_api_pwd,data_api_database,driver='mssql',encoding='utf8'):
        self.ip=data_api_ip
        self.port=data_api_port
        # self.data_api_host=self.data_api_ip
        self.host=self.ip+':'+self.port
        self.bcp_host=self.ip+','+self.port
        self.user=data_api_user
        self.pwd=data_api_pwd
        self.database=data_api_database
        self.driver = driver
        
        if driver =='mssql':
            import pyodbc
            self.db_driver2='mssql+pyodbc'
            self.db_driver='mssql+pymssql'
            
            self.df2db_engine = '{0}://{1}:{2}@{3}/{4}?charset=GBK'.format(self.db_driver,self.user, self.pwd,self.host, self.database,encoding) 
            odbc_driver=None
            for driver in pyodbc.drivers():
                if 'SQL Server Native Client' in driver:
                    odbc_driver=driver 
                    break
            if odbc_driver is not None:
                self.df2db_engine2 = '{0}://{1}:{2}@{3}/{4}?DRIVER={5}'.format(self.db_driver2,self.user, self.pwd,self.host, self.database,odbc_driver) 
            else:
                self.df2db_engine2=None
            
        elif driver == 'pg':
            self.db_driver='postgresql+psycopg2'
            self.df2db_engine = '{0}://{1}:{2}@{3}/{4}'.format(self.db_driver,self.user, self.pwd,self.host, self.database)
        elif driver == 'mysql':
            self.df2db_engine = 'mysql+pymysql://{0}:{1}@{2}/{3}?charset=utf8'.format(self.user,
                                                                                      self.pwd,
                                                                                      self.host,
                                                                                      self.database)

def get_dbsynchelper(dbcfg,csv_dir=None):
    if dbcfg.driver=='mssql':
        dbhelper=dbsynchelper(csv_dir)
        dbhelper.SetDBCfg(dbcfg)
    elif dbcfg.driver=='pg':
        dbhelper=dbsynchelper_pg(csv_dir)
        dbhelper.SetDBCfg(dbcfg)
    elif dbcfg.driver=='mysql':
        dbhelper=dbsynchelper_mysql(csv_dir)
        dbhelper.SetDBCfg(dbcfg)
    return dbhelper

class dbsynchelper:
    def __init__(self, cur_path=None,**kwargs):
        self.chunksize = 1000
        self.df2db_engine = ''
        self.logging = LOG()
        if kwargs :
            dbinfo=DataApiParams(**kwargs)
            self.SetDBCfg(dbinfo)
        if cur_path is not None:
            self.cur_path =cur_path    #os.path.dirname(os.path.realpath(__file__))
            if not os.path.isdir(self.cur_path):
                os.makedirs(self.cur_path,exist_ok=True)
        else:
            self.cur_path=temp_path

        self.table_info_cache=cachehelper(200,self.get_table_info_sql,out_date_time=3600)

    def SetDBCfg(self,dbinfo):
        self.dbinfo=dbinfo
        self.engine = create_engine(dbinfo.df2db_engine,pool_pre_ping=False) #pool_pre_ping=True 好像没生效,还是直接select 1000
        if dbinfo.driver=='mssql' and dbinfo.df2db_engine2 is not None:
            self.engine2 = create_engine(dbinfo.df2db_engine2,pool_pre_ping=False)
        else:
            self.engine2 = self.engine

    def get_table_pri_key(self,tablename):
        df=self.get_table_info(tablename)
        if df is not None:
            pri_key=df[df.Is_Pri_Key==1].column_name.to_list()
            return pri_key

    def get_table_info(self,tablename,cache=True):
        if cache:
            return self.table_info_cache.get(tablename)
        else:
            return self.get_table_info_sql(tablename)
            
    def get_table_info_sql(self,table_name):
        sql='''
            With tmp_A As
            (
            Select
            A.name,
            A.column_id,
            A.system_type_id,
            A.precision,
            A.scale,
            A.max_length,
            A.user_type_id
            From sys.columns A
            Where A.object_id = (Select object_id From sys.objects Where name = '{0}')
            )
            , tmp_B As
            (
            Select
            B.column_id
            From sys.indexes	A,
            sys.index_columns	B
            Where	A.object_id = B.object_id
            And	A.index_id	= B.index_id
            And	A.object_id = (Select object_id From sys.objects Where name = '{0}')
            And	A.is_primary_key = 1
            )
            Select
            A.column_id,
            A.name	As column_name,
            C.name	As data_type,
            A.scale	As numeric_scale,
            Case When B.column_id Is Null Then 0 Else 1 End As Is_Pri_Key,
            A.precision As numeric_precision,
            A.max_length
            From	tmp_A	A
            Left Outer Join	tmp_B	B On	A.column_id	= B.column_id
            Inner Join	sys.types	C On	A.system_type_id	= C.system_type_id and A.user_type_id = C.user_type_id
            ORDER By A.column_id
            '''.format(table_name)
        
        df = self.select(sql)
        if len(df)>0: 
            df.max_length[df.data_type=='text']=500
            return df

    #######查询
    def select(self,sql,engine=None,chunksize=None):
        # 无缓存则取数据库
        if engine is None:
            if self.dbinfo.driver=='mssql':
                engine=self.engine2
            else:
                engine=self.engine 
        try:
            result = pd.read_sql(sql, con=engine,chunksize=chunksize)
            return result
        #except (DisconnectionError,ResourceClosedError):
        except (ProgrammingError,OperationalError):
            self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
        except:
            self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
            time.sleep(10)
            self.reset()
            try:
                result = pd.read_sql(sql, con=engine,chunksize=chunksize)
                return result
            except:
                self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
                self.reset()

    def upsert_df_to_file(self,df,table_name,filename,b_delete_old=True,sep=',',del_sql=None):

        if df is None or len(df)==0:
            return         
        columninfo = self.get_table_info(table_name)
        if columninfo is None:
            self.logging.error(' table [{}] info not found'.format(table_name))
            return -1
        pri_key_list=columninfo[columninfo.Is_Pri_Key>0].column_name.to_list()
        if pri_key_list:
            index_key_list=[]
            for k in pri_key_list:
                if k not  in df.columns:
                    if k in df.index.names:
                        index_key_list.append(k)
                    else:
                        raise Exception(f'pri key {k} not exists')
            if index_key_list:
                df=df.reset_index(index_key_list)
            # df.drop_duplicates(pri_key_list,keep='last',inplace=True)  # drop duplicate rows
    # ####bcp to db ##############################################################
        from flare_cores import flare_opt
        ret=flare_opt.upsert_to_file(df, columninfo, table_name,filename, sep=sep)
        if  ret is None:
            self.logging.error('table [{table_name}]  pri_key missing !!!!!!!!!!!! ')
            return
        if b_delete_old:
            if del_sql is not None:
                self.execute2(del_sql)
            else:
                self.execute_list(ret)  #如果ret有太多句,engine2就会出问题,这里用engine1
        return ret

    def bcp2db(self,filename,table_name,sep=',',remove=True):
        cmd = r'''bcp [{0}].dbo.{1} in "{2}" -S {3} -U {4} -P {5} -c -b 5000 -m 1 -t "{6}"
                  '''.format(self.dbinfo.database,table_name, filename,self.dbinfo.bcp_host,self.dbinfo.user,self.dbinfo.pwd,sep)
        ret=os.system(cmd)
        if ret==0 and remove:
            os.remove(filename)
        return ret

    def upsert_df(self, all_df,table_name,filemark='',sep=',',dstep=60000,b_delete_old=True,del_sql=None):
        print(table_name)
        try:
            for i in range(0,len(all_df),dstep):
                df=all_df.iloc[i:i+dstep]
                filename=os.path.join(self.cur_path , f'table_name_{filemark}_{uuid.uuid1()}.tmpcsv')

                self.upsert_df_to_file(df,table_name,filename=filename,sep=sep,b_delete_old=b_delete_old,del_sql=del_sql)

                if sys.platform[:3] == 'win':
                    ret=self.bcp2db(filename,table_name,sep=sep)
                    if ret !=0:  #try again 
                        columninfo = self.get_table_info(table_name)
                        col_list=columninfo.column_name.to_list()
                        new_columns=[col for col in df.columns if col in col_list ]
                        index_name_list=[]
                        for name in df.index.names:
                            if name in col_list and name not in new_columns :
                                index_name_list.append(name)
                                new_columns.append(name)
                        if index_name_list:
                            df=df.reset_index(index_name_list)
                        df=df[new_columns]
                        df.to_sql(table_name,self.engine,index=False,if_exists='append')
                else:
                    os.remove(filename)
                    columninfo = self.get_table_info(table_name)
                    col_list=columninfo.column_name.to_list()
                    new_columns=[col for col in df.columns if col in col_list ]
                    df=df[new_columns]
                    df.to_sql(table_name,self.engine,index=False,if_exists='append')
        except:
            self.logging.error()
                
    def upsert_dflist(self, dflist, table_name,filemark='',b_delete_old=True):
        if not dflist:
            return
        newlist=[df for df in dflist if df is not None and len(df)>0]
        if newlist:
            all_df=pd.concat(newlist,sort=False)
            self.upsert_df(all_df,table_name,filemark='',b_delete_old=b_delete_old)

    #执行增，删，改
    def execute_list(self,sql_list):
        sql=None
        self.select('select 1000')   # check if engine connection is dead
        for sql in sql_list:
            try:
                with self.engine.begin() as conn:
                    conn.execute(sql)
            except(ProgrammingError,OperationalError):
                self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
            except:
                self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
                time.sleep(10)
                self.reset()
                self.engine.execute(sql)

        #执行增，删，改
    def execute_list2(self,sql_list):
        sql=None
        self.select('select 1000')   # check if engine connection is dead
        for sql in sql_list:
            try:
                with self.engine2.begin() as conn:
                    conn.execute(sql)
            except(ProgrammingError,OperationalError):
                self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
            except:
                self.logging.error(" select sql:{0} , host:{1} database:{2}".format(sql,self.dbinfo.host,self.dbinfo.database))
                time.sleep(10)
                self.reset()
                self.engine2.execute(sql)

    def reset(self):
        self.engine.dispose()
        if self.dbinfo.driver=='mssql':
            self.engine2.dispose()

    def execute(self,sql,iscommit=True):
        self.select('select 1000')   # check if engine connection is dead
        try:
            if iscommit:
                with self.engine.begin() as conn:
                    conn.execute(sql)
            else:
                self.engine.execute(sql)
        except:
            self.select('select 1000') # check if engine connection is dead

    def execute2(self,sql,iscommit=True):
        self.select('select 1000')   # check if engine connection is dead
        try:
            if iscommit:
                with self.engine2.begin() as conn:
                    conn.execute(sql)
            else:
                self.engine2.execute(sql)
        except:
            self.select('select 1000') # check if engine connection is dead
            
    def read_csv_by_table_info(self,csv_file_name,table_info,chunksize=None,remove_mark=False,encoding='utf8',sep='\t'):
        def date_handle(df):
            date_columns=table_info.column_name[table_info.data_type.str.contains('date') | table_info.data_type.str.contains('time')].to_list()
            for col in date_columns:
                df[col]=pd.to_datetime(df[col],errors='coerce')
            return df
        def remove_csv():
            if remove_mark and os.path.isfile(csv_file_name):
                os.remove(csv_file_name)
        def read_csv(csv_file_name,sep,names,converters,chunksize,encoding):
            try:
                ret=pd.read_csv(csv_file_name,sep=sep,names=names,converters=converters,chunksize=chunksize,encoding=encoding)
            except  UnicodeDecodeError :
                if 'UTF' in encoding.upper():
                    encoding='GBK'
                else:
                    encoding='UTF8'    
                ret = pd.read_csv(csv_file_name,sep=sep,names=table_info.column_name.to_list(),converters=convert_dict,chunksize=chunksize,encoding=encoding)
            return ret

        if os.path.isfile(csv_file_name):
            convert_dict={}
            for column_name ,data_type in zip(table_info['column_name'],table_info['data_type']):
                if 'text' in data_type or 'char' in data_type:
                    convert_dict[column_name]=str
            if chunksize is None:
                df = read_csv(csv_file_name,names=table_info.column_name,chunksize=None,sep=sep,converters=convert_dict,encoding=encoding)
                date_columns=table_info.column_name[table_info.data_type.str.contains('date') | table_info.data_type.str.contains('time')].to_list()
                for col in date_columns:
                    df[col]=pd.to_datetime(df[col],errors='coerce')
                return df
            else:
                iter = read_csv(csv_file_name,sep=sep,names=table_info.column_name.to_list(),converters=convert_dict,chunksize=chunksize,encoding=encoding)
                csv_iter=CSV_Iteration(iter,date_handle,remove_csv)
                return csv_iter

    def get_table_data_by_bcp(self,table,chunksize=None,encoding='utf8',sep='\t'):
        try:
            table_info=self.get_table_info(table)

            if table_info is None:
                self.logging.error(' table [{}] info not found'.format(table))
                return -1
            csv_file_name='{}/{}_{}.tmpcsv'.format(self.cur_path,table,str(uuid.uuid1()))
            bcpcmd='''bcp [{0}]..{1} out "{2}" -c -S {3} -U"{4}" -P"{5}" -t "{6}" '''.format(self.dbinfo.database,table,csv_file_name,self.dbinfo.bcp_host,self.dbinfo.user,self.dbinfo.pwd,sep)
            ret=os.system(bcpcmd)
            if ret!=0:
                ret=os.system(bcpcmd)  # try again if ret !=0:
                self.logging.error(f'sync data table :[{table}] failure')
                ret=os.system(bcpcmd)
                if ret !=0:
                    self.logging.error(f'retry sync data sql :[{table}] failure !!!! ')
                    raise Exception(f'retry sync data sql :[{table}] failure !!!!')
            df = self.read_csv_by_table_info(csv_file_name,table_info, chunksize,remove_mark=True,encoding=encoding,sep=sep)
            return df
        except:
            self.logging.error()

    def get_sql_data_by_bcp(self,sql,chunksize=None,encoding='utf8',sep='\t'):
        try:
            view_name='view_{}'.format(str(uuid.uuid1()).replace('-','_'))
            self.execute2('create view {} as {}'.format(view_name,sql))
            table_info=self.get_table_info(view_name)
            csv_file_name='{}/{}.tmpcsv'.format(self.cur_path,view_name)
            # bcpcmd='''bcp "{1}" queryout "{2}" -c -S {3}\{0} -U"{4}" -P"{5}" '''.format(self.dbinfo.database,sql,csv_file_name,self.dbinfo.bcp_host,self.dbinfo.user,self.dbinfo.pwd)
            bcpcmd='''bcp [{0}]..{1} out "{2}" -c -S {3} -U"{4}" -P"{5}" -t "{6}" '''.format(self.dbinfo.database,view_name,csv_file_name,self.dbinfo.bcp_host,self.dbinfo.user,self.dbinfo.pwd,sep)
            ret=os.system(bcpcmd)
            if ret !=0:
                self.logging.error(f'sync data sql :[{sql}] failure')
                ret=os.system(bcpcmd)
                if ret !=0:
                    self.logging.error(f'retry sync data sql :[{sql}] failure !!!! ')
                    raise Exception(f'retry sync data sql :[{sql}] failure !!!!')
            self.execute2('drop view {}'.format(view_name))
            df = self.read_csv_by_table_info(csv_file_name,table_info, chunksize,remove_mark=True,encoding=encoding,sep=sep)
            return df
        except:
            self.logging.error()

    def get_table_data(self,table,chunksize=None,encoding='utf8',bcp=True,sep='\t'):
        if sys.platform[:3] == 'win' and bcp:
            return self.get_table_data_by_bcp(table,chunksize,encoding,sep=sep)
        else:
            return pd.read_sql_table(table,self.engine,chunksize=chunksize)

    def get_sql_data(self,sql,tablename=None,chunksize=None,encoding='utf8',bcp=True,sep='\t'):
        if sys.platform[:3] == 'win' and bcp:
            return self.get_sql_data_by_bcp(sql,chunksize,encoding,sep=sep)
        else:
            return pd.read_sql(sql,self.engine,chunksize=chunksize)

    def close(self):
        self.reset() 

class dbsynchelper_pg(dbsynchelper):
    def __init__(self, cur_path=None,**kwargs):
        dbsynchelper.__init__(self,cur_path,**kwargs)

    def get_table_info_sql(self,table_all_name):
        table_name_list=table_all_name.split('.')
        if len(table_name_list)==2:
            schema_name,table_name=table_name_list
        sql=f'''SELECT
                    ordinal_position as column_id
                    , column_name
                    , data_type
                    , numeric_scale
                    , case
                        when column_name in (
                            select column_name
                            from information_schema.constraint_column_usage
                            where 1=1
                                and table_schema='{schema_name}'
                                and table_name='{table_name}'
                        ) then 1
                        else 0
                    end as "Is_Pri_Key"
                    , numeric_precision,
                    character_maximum_length as max_length
                FROM information_schema.columns
                WHERE table_schema = '{schema_name}'
                    AND table_name  = '{table_name}'
                order by column_id;'''

        df = self.select(sql)
        if len(df)>0:
            return df

    def upsert_df_to_file(self,df,table_name,filename,b_delete_old=True,sep=',',del_sql=None):
        if df is None or len(df)==0:
            return         
        columninfo = self.get_table_info(table_name)
        if columninfo is None:
            self.logging.error(' table [{}] info not found'.format(table_name))
            return -1
        pri_key_list=columninfo[columninfo.Is_Pri_Key>0].column_name.to_list()
        if pri_key_list:
            index_key_list=[]
            for k in pri_key_list:
                if k not  in df.columns:
                    if k in df.index.names:
                        index_key_list.append(k)
                    else:
                        raise Exception(f'pri key {k} not exists')
            if index_key_list:
                df=df.reset_index(index_key_list)
            # df.drop_duplicates(pri_key_list,keep='last',inplace=True)  # drop duplicate rows
    # ####bcp to db ##############################################################
        col_list=columninfo.columns[:]
        columninfo=columninfo.set_index('column_name')
        columninfo['mark']=-1
        id=0
        for col in df.columns:
            if col in columninfo.index:
                columninfo.loc[col,'mark']=id
                id+=1
        columninfo=columninfo[columninfo.mark>=0]
        columninfo=columninfo.sort_values('mark')
        columninfo.reset_index(inplace=True)
        columninfo=columninfo[col_list]
        columninfo['column_name']=[f'"{col}"' for col in columninfo.column_name]
        items=','.join(columninfo.column_name)
        df.columns=columninfo.column_name
        with open(filename,'w',encoding='utf8') as f:
            f.write(items)
            f.write('\n')
        from flare_cores import flare_opt
        del_sql_list=flare_opt.upsert_to_file(df, columninfo, table_name,filename, sep=sep,fmode='a')
        if  del_sql_list is None:
            self.logging.error('table [{table_name}]  pri_key missing !!!!!!!!!!!! ')
            return
        if b_delete_old:
            self.execute_list(del_sql_list)   
        return del_sql_list

    def bcp2db(self,filename,table_name,sep=',',remove=True):
        with open(filename,'r') as f:
            header=f.readline()[:-1]
            with self.engine.connect() as connection:
                with connection.connection.cursor() as cursor:
                    copy_cmd = '''COPY {} ({}) FROM STDIN HEADER DELIMITER ',' CSV'''.format(table_name,header)
                    cursor.copy_expert(copy_cmd, f)
                connection.connection.commit()
        if remove:
            os.remove(filename)
        return 0

    def upsert_df_by_copy(self, df,table_name,filemark='',sep=',',dstep=60000,b_delete_old=True,del_sql=None):
        print(table_name)
        try:
            info=self.get_table_info(table_name)
            index_key_list=[]
            for k in info.column_name.to_list():
                if k not  in df.columns:
                    if k in df.index.names:
                        index_key_list.append(k)
            if index_key_list:
                df=df.reset_index(index_key_list)
            pri_key_list=info[info.Is_Pri_Key>0].column_name.to_list()
            if pri_key_list:
                for key in pri_key_list:
                    if key not in df.columns:
                        raise Exception(f'pri key {k} not exists')
                
                if b_delete_old:
                    if del_sql is not None:
                        self.execute(del_sql)
                    else:
                        where=' and '.join([ f'"{k}" = %s' for k in pri_key_list])
                        sql_template=f'delete from {table_name} where {where} '
                        with self.engine.connect() as con:
                            with con.connection.cursor() as cur:
                                cur.executemany(sql_template,df[pri_key_list].values)
                            con.connection.commit()
            new_columns=[col for col in info.column_name if col in df.columns]
            df=df[new_columns]
            self.copy_df_2_db(df,table_name)
        except:
            self.logging.error()
    
    def copy_df_2_db(self,df,table_name,pre_sql=None,after_sql=None,chunksize=500000):
        if len(df.columns)==0:
            return 
        with self.engine.connect() as con:
            with con.connection.cursor() as cur:
                for i in range(0,len(df),chunksize):
                    print('COPY ', i)
                    sub_df=df.iloc[i:i+chunksize]
                    string_data_io = StringIO()
                    sub_df.to_csv(string_data_io, sep=',', index=False,header=True)
                    string_data_io.seek(0)
                    items='","'.join(df.columns)  #str(new_columns)[1:-1]
                    copy_cmd = '''COPY {} ("{}") FROM STDIN HEADER DELIMITER ',' CSV'''.format(table_name,items)
            
                    if pre_sql is not None:
                        cur.execute(pre_sql)
                    cur.copy_expert(copy_cmd, string_data_io)
                    if after_sql is not None:
                        cur.execute(after_sql)
            con.connection.commit()

    def upsert_df_by_update(self,df,table_name,add_cols=False,new_col_specs=None):

        info=self.get_table_info(table_name)
        pri_key_list=info[info.Is_Pri_Key>0].column_name.to_list()
        index_key_list=[]
        for k in pri_key_list:
            if k not  in df.columns:
                if k in df.index.names:
                    index_key_list.append(k)
                else:
                    raise Exception(f'pri key {k} not exists')
        if index_key_list:
            df=df.reset_index(index_key_list)
        if add_cols and new_col_specs:
            new_columns=df.columns
            new_col_specs=[(col,type) for col,type in new_col_specs if col in df.columns and col not in info.column_name.to_list()]
            if new_col_specs:
                self.add_columns(table_name,new_col_specs)
                info=self.get_table_info(table_name,False)
        # if add_cols:
        #     new_columns=df.columns
        #     if new_col_specs is not None:
        #         new_col_specs=[(col,type) for col,type in new_col_specs if col in df.columns and col not in info.column_name]
        #     else:
        #         new_col_specs==[(col,'real' if df[col].dtype is not object else 'varchar(100)') for col in df.columns if col not in info.column_name]
        #     if new_col_specs:
        #         self.add_columns(table_name,new_col_specs)

        else:
            new_columns=[col for col in info.column_name if col in df.columns]

        column_types=' ,\n '.join([ f'{col} {data_type} ' for data_type,col in zip(info.data_type,info.column_name) if col in df.columns])

        schema,tmp_table_name=table_name.split('.')
        tmp_table_name=f'''tmp_{tmp_table_name}_{str(uuid.uuid1()).replace('-','_')}'''
        sql1=  f'''
            DROP TABLE IF EXISTS {tmp_table_name} ;
            CREATE TEMP TABLE {tmp_table_name} (
                {column_types}      
        ) '''
        df=df[new_columns]
        items=' , '.join(new_columns)
        pri_items=' , '.join(pri_key_list)
        update_items=' , '.join([ f' {col} = excluded.{col} ' for col in new_columns if col not in pri_key_list ])
        sql2=f'''
            INSERT INTO {table_name} ({items}) SELECT {items}
            FROM {tmp_table_name} ON CONFLICT ({pri_items}) DO UPDATE SET {update_items}
        '''
        self.copy_df_2_db(df,tmp_table_name,sql1,sql2) 

    def add_columns(self, tbl_name, col_specs):
        """
        Param:
            co: sqlalchemy engine or connection
            tbl_name: table name or full table name (with schema name)
            col_specs: list of column specifications
        
        Usage:
            add_columns(engine, 'compare.factor_value_wide', [('colA', 'real', 'not null')])
        """
        def split_table_name(tbl_name):
            if '.' in tbl_name:
                schm_name, tbl_name = tbl_name.split('.')
            else:
                schm_name = None
            return schm_name, tbl_name

        schm_name, tbl_name = split_table_name(tbl_name)
        if schm_name is None:
            stmt = f'alter table "{tbl_name}"'
        else:
            stmt = f'alter table "{schm_name}"."{tbl_name}"'
        col_names = [c[0] for c in col_specs]
        
        with self.engine.begin() as co:
            tbl = sa.Table(tbl_name, sa.MetaData(schema=schm_name), autoload_with=co)
            existed = set(col_names).intersection([c.name for c in tbl.c])
            if existed:
                print(f"skip columns: {sorted(existed)}")
            
            toadd = set(col_names).difference([c.name for c in tbl.c])
            toadd = [s for s in col_specs if s[0] in toadd]
            if toadd:
                add_stmt = []
                for s in toadd:
                    s = list(s)
                    s[0] = f'"{s[0]}"'
                    add_stmt.append(f"add column {' '.join(s)}")
                stmt += '\n    ' + ', '.join(add_stmt)
                print(stmt)
                co.exec_driver_sql(stmt)
                co.connection.commit()
            else:
                print(f"no column to add to '{schm_name}.{tbl_name}'")

        return

    def get_table_data_by_copy(self,table,chunksize=None,encoding='utf8',sep='\t'):
        try:
            table_info=self.get_table_info(table)

            if table_info is None:
                self.logging.error(' table [{}] info not found'.format(table))
                return -1
            csv_file_name='{}/{}_{}.tmpcsv'.format(self.cur_path,table,str(uuid.uuid1()))
            copy_cmd=f'''COPY {table} TO STDOUT WITH CSV HEADER '''
            csv_file_name=f'{table}.csv'
            with self.engine.connect() as con:
                with con.connection.cursor() as cur:
                    with open(csv_file_name,'w') as f:
                        cur.copy_expert(copy_cmd,file=f)

            df = self.read_csv_by_table_info(csv_file_name,table_info, chunksize,remove_mark=True,encoding=encoding,sep=sep)
            return df
        except:
            self.logging.error()


class dbsynchelper_mysql(dbsynchelper):
    def __init__(self, cur_path=None,**kwargs):
        dbsynchelper.__init__(self,cur_path,**kwargs)

    def get_table_info_sql(self,tablename):
        sql = f'''SELECT
    a.ORDINAL_POSITION column_id,
    COLUMN_NAME as column_name,
    COLUMN_TYPE as data_type,
    NUMERIC_SCALE as numeric_scale,
    CASE WHEN COLUMN_KEY = 'PRI' THEN 1 ELSE 0 END as Is_Pri_Key,
    NUMERIC_PRECISION as numeric_precision,
    CHARACTER_MAXIMUM_LENGTH as max_length
FROM
    INFORMATION_SCHEMA.COLUMNS a
WHERE
    TABLE_NAME = '{tablename}'
ORDER BY
    ORDINAL_POSITION;'''

        df = self.select(sql)
        if len(df)>0:
            df.max_length[df.data_type=='text']=500
            return df

def upsert_df(self, all_df,table_name,filemark='',sep=',',dstep=60000,b_delete_old=True,del_sql=None):
        print(table_name)
        try:
            for i in range(0,len(all_df),dstep):
                df=all_df.iloc[i:i+dstep]
                filename=os.path.join(self.cur_path , f'table_name_{filemark}_{uuid.uuid1()}.tmpcsv')

                self.upsert_df_to_file(df,table_name,filename=filename,sep=sep,b_delete_old=b_delete_old,del_sql=del_sql)

                # if sys.platform[:3] == 'win':
                #     ret=self.bcp2db(filename,table_name,sep=sep)
                #     if ret !=0:  #try again 
                #         columninfo = self.get_table_info(table_name)
                #         col_list=columninfo.column_name.to_list()
                #         new_columns=[col for col in df.columns if col in col_list ]
                #         index_name_list=[]
                #         for name in df.index.names:
                #             if name in col_list and name not in new_columns :
                #                 index_name_list.append(name)
                #                 new_columns.append(name)
                #         if index_name_list:
                #             df=df.reset_index(index_name_list)
                #         df=df[new_columns]
                #         df.to_sql(table_name,self.engine,index=False,if_exists='append')
                # else:
                if 1:
                    os.remove(filename)
                    columninfo = self.get_table_info(table_name)
                    col_list=columninfo.column_name.to_list()
                    new_columns=[col for col in df.columns if col in col_list ]
                    df=df[new_columns]
                    df.to_sql(table_name,self.engine,index=False,if_exists='append')
        except:
            self.logging.error()
