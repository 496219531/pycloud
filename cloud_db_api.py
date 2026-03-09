from collections import deque
from multiprocessing import Process
import time 
from .cloud_api import *
from . import local_db_api 
logging=LOG()

def module2dbserver(process_id,core_module,queue1,queue2,cmd_arr,service_name,**kwargs):
    if type(core_module) is not str:
        function_list=get_func_from_module(core_module)
    local_db_api.process_id=process_id
    db_addr=kwargs.get('db_addr')
    if db_addr is not None:
        local_db_api.db_server_addr=db_addr
    print('process id:',process_id,'db_server_address:',db_addr)
    t0=time.time()
    while 1:
        try:
            try:
                msgid,msg_dict=queue1.get(True,2)  
            except:
                msgid =None
            if msgid is not None:
                if type(core_module)==str: ## if module is str ,means import module error  
                    logging.error(core_module)
                    msg_dict['ErrorMsg']=core_module
                    time.sleep(5)
                else:
                    func_name=msg_dict.get('FuncName')
                    if type(func_name) is str:
                        rest_func_list=[]
                    else:
                        rest_func_list=func_name[:-1]   #pip line  ,f1(args,kwargs)|f2|f3|f4|....
                        func_name=func_name[0]

                    if func_name  in core_module.__dict__:
                        func= core_module.__dict__[func_name]
                    elif func_name in local_db_api.__dict__:   # 如果是local_db_api 里的直接用
                        func=local_db_api.__dict__[func_name]
                    else:
                        func=None
                        msg_dict['ErrorMsg']='Function [{}] invalidable, module function list : [{}]  '.format(func_name,function_list)
                    if func is not None:
                        try:
                            args=msg_dict.pop('Args')
                            kwargs=msg_dict.pop('KwArgs')
                            result=func(*args,**kwargs)
                            for f_name in rest_func_list:
                                func= core_module.__dict__[f_name]
                                result=func(result)
                            msg_dict['Result']=result
                        except :
                            error_msg=traceback.format_exc()
                            logging.error(error_msg)
                            msg_dict['ErrorMsg']=error_msg
                            time.sleep(2)  #如果错误让快速结束,要让其sleep 2s ,以防止其狂消费任务
                queue2.put([msgid,msg_dict])
        except:
            logging.error()
        cmd_code=cmd_arr[process_id]  # [0] :cmd code ,[1] : status  ask 0,reply 1
        if cmd_code==1:
            try:
                local_db_api.flush()
                cmd_arr[process_id]=0  #执行成功
            except:
                cmd_arr[process_id]=-1 #执行失败
        elif cmd_code==3:
            try:
                local_db_api.flush()
                print('wait for done')
                local_db_api.wait_for_done()
                cmd_arr[process_id]=0
            except:
                logging.error()
                cmd_arr[process_id]=-1
        local_db_api.check_out_time()                  
        t1=time.time()
        if t1>t0+10:
            t0=t1
            sys.stdout.flush() 

def modulefile2dbserver(process_id,module_zip_file_name,module_name,queue1,queue2,cmd_arr,service_name,module_data=None,**kwargs):
    sys.path.insert(0,module_zip_file_name)
    core_module=import_module_by_name(module_name,module_data)
    module2dbserver(process_id,core_module,queue1,queue2,cmd_arr,service_name,**kwargs)

def modulename2dbserver(process_id,module_name,queue1,queue2,cmd_arr,service_name,**kwargs):
    core_module=import_module(module_name)
    module2dbserver(process_id,core_module,queue1,queue2,cmd_arr,service_name,**kwargs)


#这个计算节点可以接受客户注册服务，并生成工作进程运行客户的服务。平时会把状态广播到信息中心
class NodeDBServer(NodeManagerServer):
    def __init__(self,portid,master_server_addr,max_task_num=10000,white_worker_ip_list=None,black_worker_ip_list=None,max_process_num=processor_num,out_time=300):
        NodeManagerServer.__init__(self,portid,master_server_addr,max_task_num,max_process_num=processor_num,out_time=out_time) 
        db_port_id=get_order_port(self.myip)
        self.db_addr=f'tcp://127.0.0.1:{db_port_id}'
        self.db_process=Process(target=local_db_api.run_db_server,args=(self.db_addr,))
        self.db_process.start()

    def check_service(self):
        now_time=time.time()
        kill_service_list=[]
        reboot_service_list=[]
        for service_info_key,service_info in self.service_dict.items():
            alive_counte_num=sum([p.is_alive() for p in service_info['ProcessList']])
            print(service_info_key,' alive process: ',alive_counte_num, time.strftime('%D_%H:%M:%S'))
            service_info['AliveWorkerNum']=alive_counte_num
            if alive_counte_num==0:
                kill_service_list.append(service_info_key)
            elif now_time>service_info['UpdateTime']+self.out_time:
                kill_service_list.append(service_info_key)
            #todo 检查服务队列的数据，是否正常，通过未返回结果的时间过长，来尝试重启服务
         
        for k in kill_service_list:
            self.terminate_service(k)
            del self.service_dict[k]
        self.pub_status()

    def register_service(self,service_name,msgip,service_info):
        if service_name in self.service_dict:
            force_restart=service_info.get('ForceRestart')
            register_ip=self.service_dict[service_name]['RegisterIP']
            if not force_restart or register_ip !=msgip:
                return 
            else:
                self.terminate_service()
        if not os.path.isdir('./zipmodule'):
            os.mkdir('./zipmodule')
        fname=f'zipmodule/{service_name}.zip'                
        f=open(fname,'wb')
        f.write(service_info['SourceCode'])
        f.close()
        moduledata=service_info.get('ModuleData')
        if moduledata is not None:
            data_name=f'zipmodule/{service_name}.pkl'
            f=open(data_name,'wb')
            pickle.dump(moduledata,f)
            f.close()
        else:
            data_name=None
        worker_num=min(service_info['WorkerNum'],self.max_process_num)
        queue1=QueuePs()
        queue2=QueuePs()
        cmd_arr=Array('l',worker_num)
        info_dict = {'UpdateTime':time.time(),
                    'RegisterIP':msgip,
                    'TasksDict': {},
                    'HandlingDict':{},
                    'LastOverTime':time.time(),
                    'ConsumeTime':0,
                    'OverNum': 0, 
                    'TaskNum': 0 ,
                    'Queue1':queue1,
                    'Queue2':queue2,
                    'CmdArray':cmd_arr,
                    'ModuleName':service_info['ModuleName'],
                    'WorkerNum':worker_num,
                    'AliveWorkerNum':worker_num,
                    'SourceCode':service_info['SourceCode'],
                    'ModuleData':data_name,
                    'ModuleFile':fname,
                   }
        self.service_dict[service_name] = info_dict
        info_dict['ProcessList']=run_parallel(modulefile2dbserver,
                                              list(range(worker_num)),
                                              args=(fname,info_dict['ModuleName'],
                                                    queue1,queue2,cmd_arr,
                                                    service_name,info_dict['ModuleData']),
                                             kwargs={'db_addr':self.db_addr},
                                             bjoin=False)
        print('register ',service_name)
        self.service_dict[service_name].update(info_dict)
        self.pub_status()
        return worker_num
    
    def reboot_service(self,msg_clear_mark=False):
        for service,info_dict in self.service_dict.items():
            print ('reboot service ', service, time.strftime('%D_%H:%M:%S'))
            for p in info_dict['ProcessList']:
                try:
                    kill_process(p.pid)
                except OSError:
                    pass

            queue2=info_dict['queue2']
            queue2.close()
            queue2=QueuePs()
            worker_num=info_dict['WorkerNum']
            info_dict['AliveWorkerNum']=worker_num
            info_dict['ProcessList']=run_parallel(modulefile2dbserver,
                                                        list(range(worker_num)),
                                                        args=(info_dict['ModuleFile'],
                                                               info_dict['ModuleName'],
                                                               info_dict['queue1'],info_dict['queue2'],info_dict['CmdArray'],
                                                               service,
                                                               info_dict['ModuleData']),
                                                        kwargs={'db_addr':self.db_addr},
                                                        bjoin=False)
            if msg_clear_mark:
                info_dict['TasksDict']={}
                info_dict['ConsumeTime']=0
                info_dict['HandlingDict']={}
                info_dict['OverNum']=0 
                info_dict['TaskNum']=0 
            else:
                h_dict=info_dict['HandingDict']
                if h_dict:  #把进程正在处理的消息补到消息队列里
                    info_dict['TasksDict'].update(h_dict)
                

class CloudDBClient(ServiceCloudClient):
    def __init__(self,core_module,master_queue_addr,service_name=None,basnyc=True):
        ServiceCloudClient.__init__(self,core_module,master_queue_addr,service_name=None,basnyc=True)
        self.task_queue.rebalance=False #关闭再平衡 
        for func in get_func_from_module(local_db_api):  #获取所有local_db_api的函数 到远程 ,优先级弱于core_module
            self._func_wrapper(func,replace=False)  

    def drop_table(self,tablename):
        self.pub_cmd(cmd_code=cmd_map['flushfile'])
        self.truncate_table(tablename,_pub=True)   # 
        for uid,msg in self.get_results():
            print(msg)

    def save_table_to_db(self,tablename,dbname,dbaddress):
        self.pub_cmd(cmd_code=cmd_map['flushfile'])
        self.save_table_file_to_db(tablename,dbname,dbaddress,_pub=True) 
        for uid,msg in self.get_results():
            print(msg)

    def flushfile(self):
        self.pub_cmd(cmd_code=cmd_map['flushfile'])

    def wait4done(self,wait_time=100000):
        self.pub_cmd(cmd_code=cmd_map['wait4done'],wait_time=wait_time)

    def get_results(self,recv_msg_num=None,timeout=6000,retry_num=3):
        return ServiceCloudClient.get_results(self,recv_msg_num,timeout,retry_num)