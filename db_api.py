import logging
import os,time,shutil,pandas as pd
import pickle,uuid
from importlib import reload

from .parallel import run_parallel
from .Hdf5_Api import Hdf5Api,read_data
from .socket_api import TaskSender,TaskWorker
from .dbsynchelper import dbsynchelper, dbsynchelper_pg,dbsynchelper_mysql,DataApiParams
from .log1 import LOG
from .hdf5info import dtype_dict

                
result_dir='Local_DB'
csv_dir='Local_DB/csv'
os.makedirs(csv_dir,exist_ok=True)

logging=LOG()
process_id=0
last_check_time=time.time()
file_info_dict={}
dbhelper_dict={}
db_sender=None
db_server_addr='tcp://127.0.0.1:31315'
worker_num=4

def get_db_account(db_ip,db_port):
    raise Exception('要调用db_api.set_db_account_func(指定函数),该函数用以提供数据库账户信息,参数1.数据库ip,2.数据库端口号,返回1.用户id2.密码,3.数据库类型(当前支持mssql,pg,mysql)')

def set_db_account_func(func):
    global get_db_account
    get_db_account=func

def get_task_sender():
    global db_sender
    if db_sender is None:
        db_sender=TaskSender(db_server_addr)
    return db_sender

#缓存要一段时间后重连,暂定1小时
db_helper_cache_timer=time.time()
def get_db_helper(dbaddress,dbname,user=None,pwd=None,encoding='utf8',driver='mssql'):
    global dbhelper_dict,db_helper_cache_timer
    if db_helper_cache_timer+3600<time.time():
        db_helper_cache_timer=time.time()
        for v in dbhelper_dict.values():
            try:
                v['engine'].reset()   #池子变空,不会主动连接,需要连接时才会重新连接
            except:
                pass
        dbhelper_dict.clear() 
    db_key=(dbaddress,dbname,user,encoding)
    if db_key not in dbhelper_dict:
        if ',' in dbaddress:
            ip,port=dbaddress.split(',')
        else:
            ip,port=dbaddress.split(':')
        if pwd is None:
            user,pwd,driver=get_db_account(ip,port)
        dbcfg=DataApiParams(ip,port,user,pwd,dbname,driver,encoding)
    
        if dbcfg.driver=='mssql':
            create_time=time.time()
            dbhelper=dbsynchelper(csv_dir)
            dbhelper.SetDBCfg(dbcfg)
            dbhelper_dict[db_key]={'engine':dbhelper,'time':create_time}
        elif dbcfg.driver=='pg':
            create_time=time.time()
            dbhelper=dbsynchelper_pg(csv_dir)
            dbhelper.SetDBCfg(dbcfg)
            dbhelper_dict[db_key]={'engine':dbhelper,'time':create_time}
        elif dbcfg.driver=='mysql':
            create_time=time.time()
            dbhelper=dbsynchelper_mysql(csv_dir)
            dbhelper.SetDBCfg(dbcfg)
            dbhelper_dict[db_key]={'engine':dbhelper,'time':create_time}
    else:
        dbhelper=dbhelper_dict[db_key]['engine']
    return dbhelper

def wait_for_done():
    if db_sender is not None:
        db_sender.wait_for_done()

def save_df(df,tablename,groupby=None,max_cache_num=10): 
    d_dir=f'{result_dir}/{tablename}'
    if groupby is not None:
        for index,sub_df in df.groupby(groupby):
            fname=f'{d_dir}/{tablename}_{index}_{process_id}.hdf5'
            info_dict=file_info_dict.get(fname)
            if info_dict is None:
                hapi=Hdf5Api(fname,'a')
                info_dict={'fapi':hapi,'data_cache':[],'tablename':tablename}
                file_info_dict[fname]=info_dict
            info_dict['update_time']=time.time()
            info_dict['data_cache'].append(sub_df)
            if len(info_dict['data_cache'])>=max_cache_num:
                cache_df=pd.concat(info_dict['data_cache'])
                info_dict['fapi'].append_df(cache_df,tablename)
                info_dict['data_cache'].clear()
    else:
        fname=f'{d_dir}/{tablename}_{process_id}.hdf5'
        info_dict=file_info_dict.get(fname)
        if info_dict is None:
            hapi=Hdf5Api(fname,'a')
            info_dict={'fapi':hapi,'data_cache':[],'tablename':tablename}
            file_info_dict[fname]=info_dict
        info_dict['update_time']=time.time()
        info_dict['data_cache'].append(df)
        if len(info_dict['data_cache'])>=max_cache_num:
            cache_df=pd.concat(info_dict['data_cache'])
            info_dict['fapi'].append_df(cache_df,tablename)
            info_dict['data_cache'].clear()
    return 0

def check_out_time(time_out=300,check_interval=60):
    global last_check_time
    t=time.time()
    if t>last_check_time+check_interval:
        last_check_time=t
        del_time=t-time_out
        del_list=[]
        for fname ,info_dict in file_info_dict.items():
            if info_dict['update_time']<del_time:
                del_list.append(fname)
        for del_fname in del_list:
            info_dict=file_info_dict.pop(del_fname)
            hapi=info_dict['fapi']
            data_list=info_dict['data_cache']
            if data_list:
                tablename=info_dict['tablename']
                df=pd.concat(data_list)
                hapi.append_df(df,tablename)
            hapi.close()
            data_list.clear()

def flush(tablename=None):
    if tablename is None:
        del_list=list(file_info_dict.keys())
    else:
        del_list=[k for k,info_dict in file_info_dict.items() if info_dict['tablename']==tablename]
    for del_fname in del_list:
        info_dict=file_info_dict.pop(del_fname)
        hapi=info_dict['fapi']
        data_list=info_dict['data_cache']
        if data_list:
            tablename=info_dict['tablename']
            df=pd.concat(data_list)
            hapi.append_df(df,tablename)
        hapi.close()
        data_list.clear()
    return 0
       
def truncate_table(tablename):
    d_dir=f'{result_dir}/{tablename}'
    if os.path.exists(d_dir):
        shutil.rmtree(d_dir)
    return 0

def get_df(tablename):
    pass

def save_df_to_db(df,table_name,db_name,db_address_list,fname_mark='',delete_old=True,sep=',',async_save=True,**kwargs):
    filename=os.path.abspath(f"{csv_dir}/{db_name}_{table_name}_{fname_mark}_{uuid.uuid1()}.csv")
    dbaddress=db_address_list[0]
    dbhelper=get_db_helper(dbaddress,db_name)
    delsql_list=dbhelper.upsert_df_to_file(df,table_name,filename,b_delete_old=False,sep=sep)
    if type(delsql_list) is not list:
        return 
    if async_save:
        db_sender=get_task_sender()
        if delete_old:
            delsql_file=filename[:-3]+'delsql'
            with open(delsql_file,'wb') as f:
                pickle.dump(delsql_list,f)
        msg_dict={'FileName':filename,'DBAddress':db_address_list,'DBName':db_name,'TableName':table_name,'FormatType':'CSV'}
        msg_dict.update(kwargs)
        db_sender.send_task(msg_dict)
    else:
        for dbaddress  in db_address_list:
            dbhelper=get_db_helper(dbaddress,db_name)
            if delete_old:
                dbhelper.execute_list(delsql_list)
            dbhelper.bcp2db(filename,table_name,sep,remove=False)
        os.remove(filename)

def save_table_file_to_db(tablename,db_name,db_address_list,file_list=None):
    if file_list is None:
        d=f'{result_dir}/{tablename}'
        file_list=[d+'/'+f for f in os.listdir(d) if '.hdf5' in f]
    if not file_list:
        return 
    file_list.sort()
    msg_dict={'DBAddress':db_address_list,'DBName':db_name,'TableName':tablename,'FormatType':'HDF5'}
    db_sender=get_task_sender()
    for filename in file_list:
        msg_dict['FileName']=filename
        db_sender.send_task(msg_dict)
        
def wait_for_done():
    if db_sender is not None:
        db_sender.wait_for_done()

def db2hdf5(table_dict,dbaddress,dbname,dbpath=None,save_filename=None,update=False):
    dbhelper=get_db_helper(dbaddress,dbname)
    if dbpath is None:
        dbpath = '{}/{}'.format(result_dir,dbname)
    if not os.path.isdir(dbpath):
        os.mkdir(dbpath)
    # BenchmarkYield
    table = table_dict['table_name']
    sql_data=table_dict.get('input_sql')
    a=None
    if save_filename is None:
        filename = '{}/{}.h5'.format(dbpath, table)
        tmp_filename = '{}/{}_tmp.h5'.format(dbpath, table)
    else:
        filename = '{}/{}.h5'.format(dbpath, save_filename)
        tmp_filename = '{}/{}_tmp.h5'.format(dbpath, save_filename)

    if sql_data is None and table in dtype_dict: 
        col_list = ','.join([col for col in dtype_dict[table].fields.keys() if col != 'UpdateTime'])
        sql_data = f''' select {col_list} from [{dbname}]..{table} where 1=1 '''
        condition=table_dict.get('condition')
        if condition is not None:
            sql_data+= f' and {condition} '
    if update:
        try:
            a=read_data(f'Local_DB/{dbname}/{table}.h5',table)
            if a is not None:
                uf=table_dict['update_field']
                start_date=a[uf].astype('<M8[ns]').max()-pd.Timedelta(days=30)
                if 'where' in sql_data:
                    sql_data+= f" and {uf}>='{start_date.date()}' "
                else:
                    sql_data+= f" where {uf}>='{start_date.date()}' "
        except:
            logging.error() 
            a=None
    print(sql_data)

    hdf_api = Hdf5Api(tmp_filename, 'w')
    # 字典处理
    is_bcp = table_dict.get('is_bcp')
    if is_bcp is None:
        is_bcp=1
    try:
        
        if sql_data is None:
            df_iter = dbhelper.get_table_data(table, chunksize=10000, bcp=is_bcp)
        else:
            df_iter = dbhelper.get_sql_data(sql_data, chunksize=10000, bcp=is_bcp)
        if df_iter is None:
            raise Exception(f'data wrong {table}')
        for df in df_iter:
            if df is None:
                break
            print('sync',len(df))
            df['UpdateTime'] = time.time_ns()
            hdf_api.append_df(df, table)
        print('get data table :{0}'.format(table))
    except:
        logging.error()
        time.sleep(10)
    
    if a is not None:
        df=hdf_api.read_rows(table)
        hdf_api.close()
        df=pd.concat([a,df])
        pks=table_dict.get('pri_keys')
        if pks:
            df.drop_duplicates(pks,keep='last',inplace=True)
        hdf_api = Hdf5Api(tmp_filename, 'w')
        hdf_api.append_df(df,table)
    hdf_api.close()
    
    if os.path.isfile(filename):
        os.remove(filename)
    ret = os.system(f'ptrepack --chunkshape auto {tmp_filename} {filename}')
    if ret ==0:
        os.remove(tmp_filename)
    else:
        os.rename(tmp_filename,filename)

def read_from_h5(filename,tablename=None,column_list=None):
    hdf_api=None
    try:
        hdf_api=Hdf5Api(filename,mode='r')
        if tablename is None:
            tablename=hdf_api.get_table_name_list()[0]
        ret=hdf_api.read_rows(tablename,column_list)
        hdf_api.close()
        if ret is not None and len(ret)>0:
            return ret
    except:
        logging.error(f'hdf_file:{filename}')
        if hdf_api is not None:
            hdf_api.close()

def read_from_h5_by_table_list(filename,table_list=None):
    hdf_api=None
    try:
        hdf_api=Hdf5Api(filename,mode='r')
        if table_list is None:
            table_list=hdf_api.get_table_name_list()
        ret_dict={}
        for tablename in table_list:
            ret_dict[tablename]=hdf_api.read_rows(tablename)
        hdf_api.close()
        return ret_dict
    except:
        logging.error(f'hdf_file:{filename}')
        if hdf_api is not None:
            hdf_api.close()

def read_from_pkl(filename,delete_mark=True):
    try:
        f=open(filename,'rb')
        data=pickle.load(f)
        f.close()
        if delete_mark:
            os.remove(filename)
        return data
    except:
        logging.error(f'pickle_file_name:{filename}')

def write_into_pkl(filename,dbname,obj):
    try:
        filename='{}/{}/{}'.format(result_dir,dbname,filename)
        with open(filename,'wb') as f:
            pickle.dump(obj,f)
        return os.path.abspath(filename)
    except:
        logging.error()

def data_to_db(data_dict):
    dbname=data_dict['DBName']
    dbaddress_list=data_dict['DBAddress']
    if isinstance(dbaddress_list,str):
        dbaddress_list=[dbaddress_list]
    for dbaddress  in dbaddress_list:
        dbhelper=get_db_helper(dbaddress,dbname)
        if dbhelper is None:
            continue 
        break
    if dbhelper is None:
        return
    dstep=60000
    fname=data_dict['FileName']
    tablename=data_dict.get('TableName')
    format_type=data_dict.get('FormatType')  # HDF , PKL ,CSV (单表)
    delete_old_mark = data_dict.get('DeleteOld')
    df_dict = None
    if format_type == 'PKL':
        df_dict=read_from_pkl(fname,delete_mark=True)
    elif format_type == 'HDF5':
        if tablename is None: #读取所有table
            df_dict=read_from_h5_by_table_list(fname)
        else:
            df_dict={tablename:read_from_h5(fname,tablename)}

    if format_type == 'CSV':
        df=None
        del_file=fname[:-3]+'delsql'
        csv_file=fname
        del_list=[]
        if os.path.isfile(del_file):
            with open(del_file,'rb') as f:
                del_list=pickle.load(f)
            os.remove(del_file)
        for dbaddress in dbaddress_list:
            dbhelper=get_db_helper(dbaddress,dbname)
            if dbhelper is None:
                continue 
            dbhelper.execute_list(del_list)
            dbhelper.bcp2db(csv_file,tablename,remove=False)
        os.remove(csv_file)
    else:
        fname=fname.split('\\')[-1].split('/')[-1].split('.')[0]
        if not isinstance(df_dict,dict):
            df_dict={tablename:df_dict}
        for table,tmp_df in df_dict.items():
            if tmp_df is None:
                continue
            if isinstance(tmp_df,list):
                tmp_df=pd.concat(tmp_df)
            if 'FundID' in tmp_df and 'PartID' not in tmp_df:
                tmp_df['PartID']=tmp_df.FundID%20
            elif 'FundID' in tmp_df.index.names and 'PartID' not in tmp_df:
                tmp_df['PartID']=tmp_df.index.get_level_values('FundID')%20
            for i in range(0,len(tmp_df),dstep):
                sub_df=tmp_df.iloc[i:i+dstep]
                csv_file=f'{csv_dir}/{table}_{fname}_{uuid.uuid1()}.csv'
                del_list=dbhelper.upsert_df_to_file(sub_df,table,csv_file,b_delete_old=False)
                if not isinstance(del_list,list):
                    continue 
                ret=-1
                for dbaddress in dbaddress_list:
                    dbhelper=get_db_helper(dbaddress,dbname)
                    if dbhelper is None:
                        continue 
                    if delete_old_mark:
                        dbhelper.execute_list(del_list)
                    ret=dbhelper.bcp2db(csv_file,table,remove=False)
                    if ret!=0:
                       dbhelper.execute_list(del_list) 
                       dbhelper.bcp2db(csv_file,table,remove=False)
                if ret==0:
                    os.remove(csv_file)

def run_db_server(addr=db_server_addr,s_worker_num=None):
    tw=TaskWorker(addr,data_to_db)
    if s_worker_num is None:
        s_worker_num=worker_num
    tw.run(worker_num=s_worker_num)

def upsert_df_pg(df,table_name,db_name,db_address,b_delete_old=True,del_sql=None):
    dbhelper=get_db_helper(db_address,db_name)
    if dbhelper.dbinfo.driver=='pg':
        dbhelper.upsert_df_by_copy(df,table_name,b_delete_old=b_delete_old,del_sql=del_sql)
    else:
        dbhelper.upsert_df(df,table_name,b_delete_old=b_delete_old,del_sql=del_sql)

def write_into_h5(filename,dbname,data_dict,mode='a'):
    f=None
    try:
        filename='{}/{}/{}'.format(result_dir,dbname,filename)
        if mode=='w' and os.path.isfile(filename):
            os.remove(filename)
        f = Hdf5Api(filename,mode=mode)
        f.write_into_h5(data_dict)
        f.close()
        return os.path.abspath(filename)
    except:
        logging.error()
        if f is not None:
            f.close()



            