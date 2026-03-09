import time
def _run_udf(info_addr,port=None):
    import importlib
    import pycloud
    importlib.reload(pycloud)
    if port is None:
        ip=pycloud.get_local_ip()
        port=pycloud.get_order_port(ip)
    a=pycloud.NodeWorkerManager(port,info_addr)
    a.run()

def run_worker_forever(info_pub_addr,port=None,*args,**kwargs):
    '''
    系统自动更新后,所有module都会更新并自动重启
    '''
    while 1:
        _run_udf(info_pub_addr,port,*args,**kwargs)

def _run_module(info_pub_addr,port,module,service_name,worker_num): #when public update, send message to queue to reboot analyzer , 1 worker is enough
    import importlib
    import pycloud
    if port is None:
        ip=pycloud.get_local_ip()
        port=pycloud.get_order_port(ip)
    _worker=pycloud.CloudWorker(module,port,info_pub_addr,service_name=service_name,process_num=worker_num)
    _worker.run()
    try:
        importlib.reload(pycloud)
        importlib.reload(module)
    except:
        import traceback
        traceback.print_exc()

def run_module_forever(info_pub_addr,port=None,*args,**kwargs):
    '''
    系统自动更新后,所有module都会更新并自动重启
    '''
    while 1:
        _run_module(info_pub_addr,port,*args,**kwargs)

def _get_file_data(fname):
    with open(fname,'rb') as f:
        data=f.read()
    return data
 
def upgrade_system(info_req_addr,sync_file_names,once_cmd_list=None,all_cmd_list=None,reboot=False):
    '''sync_file_names: 需要同步的文件列表,
       once_cmd_list: 需要一个ip只执行一次的命令,
       all_cmd_list
    '''
    from pycloud import CloudClient
    if once_cmd_list is None:
        once_cmd_list=[]
    if all_cmd_list is None:
        all_cmd_list=[]
    client=CloudClient(None,info_req_addr)
    msg={
        'Files':{k:_get_file_data(k) for k in sync_file_names},
        'Cmds':once_cmd_list+all_cmd_list,
        'Reboot':reboot,
        }
    msg2={
        'Files':msg['Files'],
        'Cmds':all_cmd_list,
        'Reboot':reboot,
    }

    client.check_update()
    all_worker=client.get_worker_info(None)
    client.task_queue.new_queue_end(all_worker)
    ready_ip_list=[]
    tmp_addr_list=[]
    for addr in client.worker_addr_list:
        ip=addr.replace('//','').split(':')[1]
        if ip in ready_ip_list:
            tmp_addr_list.append(addr)
        else:
            ready_ip_list.append(ip)
            client.task_queue.put(msg,'UpdateSys',addr=addr)
    if reboot :
        time.sleep(10) #对于不用执行once cmd 的结点,等待10s,再重启
    for addr in tmp_addr_list:
        client.task_queue.put(msg2,'UpdateSys',addr=addr)


def run_info_center(req_port,pub_port,flask_port=8038):       
    from pycloud import InfoCenter 
    a=InfoCenter(req_port,pub_port)
    a.run(flask_port=flask_port)

def run_db_server(addr,s_worker_num=None):
    '''异步导入数据库,不返回结果,可以通过查询,检查是否所有任务完成
    '''
    from pycloud.db_api import run_db_server
    run_db_server(addr,s_worker_num)

def run_func_server_without_return(func,addr,worker_num=None):
    '''异步执行func,完成后不返回任何结果,可以通过查询,检查是否所有任务完成
    '''
    from pycloud.socket_api import TaskWorker
    tw=TaskWorker(addr,func)
    tw.run(worker_num=worker_num)

def send_tasks_to_server_without_return(addr,task_list,join=True,check_interval=10):
    '''异步发送任务,并查询是否已执行完成,对应的server是TaskWorker
    '''
    from pycloud.socket_api import TaskSender
    sender=TaskSender(addr)
    for task in task_list:
        sender.send_task(task)
    if join:
        sender.wait_for_done(check_interval)

def send_tasks_to_server(addr,task_list,join=True,check_interval=10):
    '''异步发送任务,并查询是否已执行完成,对应的server是TaskWorker
    '''
    from pycloud.socket_api import TaskSender
    sender=TaskSender(addr)
    for task in task_list:
        sender.send_task(task)
    if join:
        sender.wait_for_done(check_interval)

def call_func_remote(addr,service_name,func_name,*args,**kwargs):
    '''远程执行函数,前提是远程有相应的服务
    '''
    from pycloud import CloudClientSimple
    client=CloudClientSimple(addr,service_name)
    ret=client.put(func_name,*args,**kwargs)
    print(ret)
    return ret

def _register_service(moudle,addr,source_list,single_file_name,service_name=None,node_num=5,node_pattern_list=None,module_data=None):
    '''
    '''
    from pycloud import CloudClientUDF
    calc_factor_api = CloudClientUDF(moudle,addr,service_name=service_name,async_mode=3) #没用
    calc_factor_api.register(source_list, node_num,node_addr_list=node_pattern_list,module_data=module_data)

    while 1: 
        try:
            with open(single_file_name,'wb') as f:
                f.write(time.time())
        except:
            pass
        time.sleep(3)
    
def register_service_singleton(module,addr,source_list,service_name=None,node_num=5,node_pattern_list=None,module_data=None):
    import os
    if service_name is None:
        from pycloud import get_local_ip 
        local_ip=get_local_ip()
        service_name=f'{module.__name__}_{local_ip}'
    single_file_name=f'.{service_name}'
    if os.path.isfile(single_file_name):
        t=time.time()
        mtime=os.path.getmtime(single_file_name)
        if t<mtime+6: #1分钟没更新
            print(f'{service_name} is already running')
            time.sleep(10)
        else:
            _register_service(module,addr,source_list,single_file_name,service_name=service_name,node_num=node_num,node_pattern_list=node_pattern_list,module_data=module_data) 
    else:
        _register_service(module,addr,source_list,single_file_name,service_name=service_name,node_num=node_num,node_pattern_list=node_pattern_list,module_data=module_data) 






