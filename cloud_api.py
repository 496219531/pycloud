from collections import deque
import types
from threading import Thread
from io import BytesIO
import pandas as pd
from .socket_api import *
from .import_utility import *
from .flask_app import app
from .share_memory_api import encode as shm_encode


version_test='aaaaabbbb11'

####
####这是信息中心,负责联络计算结点与客户之间的中介,
####计算结点向信息中心注册结点信息,并pub计算状态给计算中心  
# ###客户向信息中心查询申请计算结点的信息,得到信息后直接与结点联系,每个结点有一个任务消息队列,管理内部的多个计算进程.
class InfoCenter:
    def __init__(self,ask_portid,pub_portid,heart_beat_time=30,white_worker_ip_list=None,black_worker_ip_list=None):
        self.portid1=ask_portid
        self.portid2=pub_portid
        self.queue_addr='tcp://*:{}'.format(ask_portid)
        self.sub_addr='tcp://*:{}'.format(pub_portid)
        self.heart_beat_time=heart_beat_time
        self.update_time_dict={}
        self.white_worker_ip_list=white_worker_ip_list
        self.black_worker_ip_list=black_worker_ip_list
        self.last_check_time=time.time()
        self.serivce_info_dict={}
        self.unsupport_register_list=[]

    def heart_beat(self,info_dict_list):
        for info_dict in info_dict_list:
            print('heart beat',info_dict,time.strftime('%D_%H:%M:%S'))
            status_dict=info_dict.get('ServiceInfo')
            worker_path=info_dict.get('NetPath')
            support_register_mark=info_dict.get('Support_Register')
            if support_register_mark is None:
                support_register_mark=True
            if not support_register_mark and worker_path not in self.unsupport_register_list:
                self.unsupport_register_list.append(worker_path)
            if worker_path not in self.serivce_info_dict:
                print(f'new node {worker_path} is on line')
            self.serivce_info_dict[worker_path]=status_dict
            self.update_time_dict[worker_path]=time.time()

    def querry_worker_info(self,service_name=None,only_support_register=False):
        if only_support_register:
            if service_name is None or '':
               return dict([(w_path,vs) for w_path,vs in self.serivce_info_dict.items() if w_path not in self.unsupport_register_list ])
            return dict([(w_path,vs) for w_path,vs in self.serivce_info_dict.items() if service_name in vs['ServiceName'] and w_path not in self.unsupport_register_list ]) 
        else:
            if service_name is None or '':
                return self.serivce_info_dict
            return dict([(w_path,vs) for w_path,vs in self.serivce_info_dict.items() if service_name in vs['ServiceName'] ])

    def querry_serivce_info(self,worker_path):
        if worker_path is None or '':
            return self.serivce_info_dict
        return self.serivce_info_dict.get(worker_path)

    def update_worker_info(self):
        now=time.time()
        if now<self.last_check_time+2:
            return
        self.last_check_time=now
        del_key_list=[]
        for k,v in self.update_time_dict.items():
            t=v
            if time.time()>t+self.heart_beat_time:
                del_key_list.append(k)  
        for k in del_key_list:
            print(f'{k} off line ')
            del self.update_time_dict[k] 
            del self.serivce_info_dict[k]
            if k in self.unsupport_register_list:
                self.unsupport_register_list.remove(k)

    def run(self,flask_port=None):
        if flask_port is not None:
            app.service_dict=self.serivce_info_dict
            host=get_local_ip()
            flask_thread=Thread(target=app.run,kwargs={'host':host,'port':flask_port})
            flask_thread.start()
        rep_end =Manager(self.queue_addr)
        sub_end=StatusSub(self.sub_addr)

        recv_time=time.time()
        t0 = time.time()
        while 1:
            try:
                status_msg_list=sub_end.recvs(0.001)
                if status_msg_list is not None:
                    self.heart_beat(status_msg_list)
                msg_dict_list = rep_end.recvs(0.001)
                if msg_dict_list is not None:
                    for msg_dict,stype,_,addr in msg_dict_list:
                        msgtype = msg_dict['MsgType']
                        msg_ip = msg_dict['SenderIP']
                        msg = msg_dict.get('Msg')
                        print(msgtype,msg_ip,msg) 
                        self.update_worker_info()
                        if msgtype == 'QURREY_SERVICE':
                            ret=self.querry_serivce_info(**msg)

                        elif msgtype == 'QURREY_WORKER':
                            ret=self.querry_worker_info(**msg)

                        else:
                            ret=-3
                        rep_end.reply(ret,addr,serializer_type=stype)
                if status_msg_list is None and msg_dict_list is None:
                    t1 = time.time()
                    if t1 > t0 + 60:
                        print('waitting for msg   .....',time.strftime('%D_%H:%M:%S'))
                        t0 = t1
                        sys.stdout.flush()
                    if t1>recv_time+60:
                        time.sleep(1)
                else:
                    recv_time=time.time()
            except:
                logging.error()


#这个计算节点可以接受客户注册服务，并生成工作进程运行客户的服务。平时会把状态广播到信息中心,不能进行本地存储
class NodeWorkerManager():
    def __init__(self,portid,master_server_addr,max_task_num=10000,white_worker_ip_list=None,black_worker_ip_list=None,max_process_num=processor_num,out_time=300):
        self.portid=portid
        self.myip=get_local_ip()
        self.out_queue_addr=f'tcp://{self.myip}:{portid}'
        self.master_server_addr=master_server_addr
        self.max_process_num=max_process_num
        self.max_task_num=max_task_num
        self.service_dict={}  #确认可用
        self.tmp_service_dict={} #临时,未确认可用
        self.white_worker_ip_list=white_worker_ip_list
        self.black_worker_ip_list=black_worker_ip_list
        self.rep_end = Manager(self.out_queue_addr)
        self.sync_pub_end = StatusPub(self.master_server_addr)
        self.out_time=out_time
        self.support_register_mark=True

    def run(self):
        t_sync = 0
        t_flush = 0
        t_cmd = 0

        recv_time=time.time()
        cmd_status_dict={}
        while 1:  
            result=None  
            for service_name ,info_dict in self.service_dict.items():
                handing_dict=info_dict['HandlingDict']
                task_dict = info_dict['TasksDict']
                queue1=info_dict['Queue1']
                queue2=info_dict['Queue2']
                ret=None
                try:
                    for i in(range(8)):
                        try:
                            result=queue2.get_nowait() #小心等待
                            recv_time=time.time()
                        except Empty:
                            break 
                        ret_msg_id,ret_status,retmsg=result
                        if ret_msg_id in handing_dict:
                            now_time=time.time()
                            if ret_status==2:  #分块传输
                                old_stype,old_addr,begin_time=handing_dict[ret_msg_id]
                            else:
                                old_stype,old_addr,begin_time=handing_dict.pop(ret_msg_id)
                                info_dict['ConsumeTime']+=now_time-begin_time
                                info_dict['LastOverTime']=now_time
                                info_dict['OverNum']+=1
                            self.rep_end.reply(retmsg,addr=old_addr,serializer_type=old_stype)
                except:
                    logging.error()

                while len(handing_dict)<24 and len(task_dict)>0:
                    mid=next(iter(task_dict))
                    ret=task_dict.pop(mid)
                    if ret is None:
                        continue
                    msg,stype,addr,msg_ip=ret
                    handing_dict[mid]=(stype,addr,time.time())
                    queue1.put_nowait([mid,msg])  
            try: 
                msg_dict_list=self.rep_end.recvs(0,8)
                if msg_dict_list is not None:
                    for msg_dict,stype,msg_id,addr in msg_dict_list:
                        try:
                            msgtype = msg_dict['MsgType']
                            service_name = msg_dict.get('Service')
                            msg_ip = msg_dict.get('SenderIP')
                            msg=msg_dict.get('Msg') 

                            if msgtype!='HeartBeat':
                                recv_time=time.time()
                
                            if msgtype=='UpdateSys' and msg_ip==self.master_server_addr.replace('//','').split(':')[1]: #ip必须是info_center的ip,才有权限,后面加其他校验
                                if isinstance(msg,bytes):
                                    msg=serializer.loads(msg)
                                self.update_system(msg)
                                self.rep_end.reply(0,addr=addr,serializer_type=stype)
                                if msg.get('Reboot'): #如果需要重启,直接结束
                                    return  
                                continue
                            if service_name not in self.service_dict :
                                if msgtype=='Register':
                                    if isinstance(msg,bytes): #如果msg未解压,要先解压
                                        msg=serializer.loads(msg)  #
                                    ret=self.register_service(service_name,msg_ip,msg)
                                    #2遍
                                    if ret<0:
                                        self.rep_end.reply(ret,addr=addr,serializer_type=stype)
                                    else:
                                        #进行下一步测试,模块是否正常加载
                                        info_dict = self.tmp_service_dict[service_name]
                                        cmd_arr=info_dict['CmdArray']  #通信,信号标志位,
                                        for j in range(len(cmd_arr)):
                                            cmd_arr[j]=1
                                        cmd_status_dict[service_name]={'CmdArray':cmd_arr,'OutTime':time.time()+200,'Cmd':1,'Addr':addr} 
                                else:
                                    self.rep_end.reply(-1,addr=addr,serializer_type='pickle1')
                            else:
                                info_dict = self.service_dict[service_name]
                                task_dict = info_dict['TasksDict']
                                if msgtype=='PUTMSG':
                                    info_dict['UpdateTime']=time.time()
                                    if msg_id in task_dict:
                                        self.rep_end.reply(-2,addr=addr,serializer_type='pickle1')
                                    else:
                                        print(service_name,msgtype,msg_ip) 
                                        task_dict[msg_id]=(msg,stype,addr,msg_ip)
                                        # self.rep_end.reply(0,addr=addr,serializer_type='pickle1')
 
                                        info_dict['TaskNum']+=1
                                        if len(task_dict)>self.max_task_num :
                                            #todo 把后面的消息缓存到本地
                                            logging.info('warning!!!!!! the tasks number {} is more than {}'.format(len(task_dict),self.max_task_num))
                                
                                elif msgtype=='CANCEL':
                                    print(service_name,msgtype,msg_ip) 
                                    cancel_msgid_list=msg
                                    del_num=0
                                    if cancel_msgid_list:
                                        for mid in cancel_msgid_list:
                                            if mid in task_dict and msg_ip==task_dict[mid][-1]:
                                                del task_dict[mid]
                                                del_num+=1
                                    else:
                                        for mid in list(task_dict.keys()):
                                            if msg_ip==task_dict[mid][-1]:
                                                del task_dict[mid]
                                                del_num+=1
                                    info_dict['TaskNum']-=del_num                          
                                    self.rep_end.reply(0,addr=addr,serializer_type=stype)
                                    
                                elif msgtype=='Register':
                                    if isinstance(msg,bytes): #如果msg未解压,要先解压
                                        msg=serializer.loads(msg)  #
                                    ret=self.register_service(service_name,msg_ip,msg)
                                    self.pub_status()
                                    self.pub_status()
                                    self.rep_end.reply(ret,addr=addr,serializer_type=stype)

                                elif msgtype=='UnRegister':
                                    ret=self.unregister_service(msg_ip,service_name)
                                    #2遍
                                    self.pub_status()
                                    self.pub_status()
                                    self.rep_end.reply(ret,addr=addr,serializer_type=stype)

                                elif msgtype=='Cmd': ####执行db操作吧
                                    cmd_code=msg['CmdCode']  #操作代码,只有指定的几种操作
                                    cmd_arr=info_dict['CmdArray']  #通信,信号标志位,
                                    if (np.array(cmd_arr)>0).sum()>0:
                                        self.rep_end.reply(-7,addr=addr,serializer_type='pickle1')
                                    else:
                                        process_id=msg.get('ProcessID')
                                        if process_id is None:
                                            for j in range(len(cmd_arr)):
                                                cmd_arr[j]=cmd_code
                                        else:
                                            cmd_arr[process_id]=cmd_code
                                        wait_time=msg['WaitTime']
                                        cmd_status_dict[service_name]={'CmdArray':cmd_arr,'OutTime':time.time()+wait_time,'Cmd':cmd_code,'Addr':addr}
                                        
                                elif msgtype=='HeartBeat':
                                    info_dict['UpdateTime']=time.time()
                                    self.rep_end.reply(info_dict['AliveWorkerNum'],addr=addr,serializer_type=stype)

                                else:
                                    self.rep_end.reply(-3,addr=addr,serializer_type='pickle1')
                        except:
                            e=traceback.format_exc()
                            print(e)
                            logging.error(e)
                            self.rep_end.reply(-6,addr=addr,serializer_type='pickle1')

                t=time.time()

                if t>recv_time+31:
                    if int(t-recv_time)%60==0:
                        print('waitting for msg   .....')
                    time.sleep(0.1)

                if t>t_cmd+1:
                    del_list=[]
                    for s_name ,cmd_dict in cmd_status_dict.items():
                        if cmd_dict:
                            cmd_code=cmd_dict['Cmd']
                            cmd_arr=cmd_dict['CmdArray']
                            addr=cmd_dict['Addr']
                            np_arr=np.array(cmd_arr)
                            info_dict=self.tmp_service_dict.get(s_name)
                            if info_dict is None:
                                self.rep_end.reply(-len(np_arr),addr=addr,serializer_type='pickle1')
                            if(np_arr>0).sum()==0 or t>cmd_dict['OutTime']:
                                ret=(np_arr!=0).sum() #不成功+执行超时数
                                del_list.append(s_name)
                                for j in range(len(cmd_arr)):
                                    cmd_arr[j]=0
                                if cmd_code==1:  #检验是否import成功
                                    if ret>0 :
                                        p_list=info_dict['ProcessList']
                                        for i,p in enumerate(p_list):
                                            if np_arr[i]!=0:
                                                kill_process(p)
                                                # p.terminate()
                                                # p.join()
                                    if ret==len(np_arr): #全部不成功,返回
                                        self.rep_end.reply(-13,addr=addr,serializer_type='pickle1')
                                    else:#返回成功个数
                                        self.service_dict[s_name]=info_dict #更新到正式
                                        self.pub_status()
                                        self.pub_status()
                                        self.rep_end.reply(len(np_arr)-ret,addr=addr,serializer_type='pickle1')
                                    del self.tmp_service_dict[s_name]  #删除临时
                                else:#返回失败个数
                                    self.rep_end.reply(-ret,addr=addr,serializer_type='pickle1')
                                
                    for del_key in del_list:
                        del cmd_status_dict[del_key]
                    t_cmd=t
                if t>t_sync+4:
                    t_sync=t
                    self.check_service()
                if t > t_flush + 10:
                    t_flush = t
                    sys.stdout.flush()
            except:
                logging.error()
                

    def pub_status(self):
        status_dict={ 'ServiceName':list(self.service_dict.keys()),
                      'ConsumeTime':[v['ConsumeTime'] for v in self.service_dict.values()],
                      'WorkerNum':[v['WorkerNum'] for v in self.service_dict.values()],
                      'OverNum':[v['OverNum'] for v in self.service_dict.values()],
                      'TaskNum':[v['TaskNum'] for v in self.service_dict.values()],
                      'UpDateTime':[time.strftime('%D_%H:%M:%S')]* len(self.service_dict),
                      }
        msg={'ServiceInfo':status_dict ,'NetPath':self.out_queue_addr,'Support_Register':self.support_register_mark}
        # print(msg)
        self.sync_pub_end.send(msg)

    def reboot_service(self,service,msg_clear_mark=False):
        info_dict=self.service_dict.get(service)
        if info_dict is not None:
            print ('reboot service ', service, time.strftime('%D_%H:%M:%S'))
            for p in info_dict['ProcessList']:
                try:
                    kill_process(p)
                    # p.terminate()
                    # p.join()
                except OSError:
                    pass
            queue1=info_dict.get('Queue1')
            if queue1:
                queue1.close()
            queue2=info_dict.get('Queue2')
            if queue2:
                queue2.close()
            queue1,queue2=create_queue_pair()
            info_dict['Queue1']=queue1
            info_dict['Queue2']=queue2

            info_dict['LastOverTime']=time.time()

            worker_num=info_dict['WorkerNum']
            info_dict['AliveWorkerNum']=worker_num
            info_dict['ProcessList']=run_parallel(modulefile2server,list(range(worker_num)),
                                                        args=(info_dict['ModuleFile'],
                                                               info_dict['ModuleName'],
                                                               info_dict['Queue1'],info_dict['Queue2'],info_dict['CmdArray'],
                                                               service,
                                                               info_dict['ModuleData']),bjoin=False)
            if msg_clear_mark:
                info_dict['TasksDict']={}
                info_dict['ConsumeTime']=0
                info_dict['HandlingDict']={}
                info_dict['OverNum']=0 
                info_dict['TaskNum']=0 
            else:
                h_dict=info_dict['HandlingDict']
                info_dict['HandlingDict']={}
                if h_dict:  #把进程正在处理的消息补到消息队列里
                    info_dict['TasksDict'].update(h_dict)

    def check_service(self):
        now_time=time.time()
        kill_service_list=[]
        reboot_service_list=[]
        for service_info_key,service_info in self.service_dict.items():
            alive_counte_num=sum([p.is_alive() for p in service_info['ProcessList']])
            print(service_info_key,' alive process: ',alive_counte_num, time.strftime('%D_%H:%M:%S'))
            service_info['AliveWorkerNum']=alive_counte_num
            if alive_counte_num==0:
                reboot_service_list.append(service_info_key)
            #注册端heart beat 超时
            elif now_time>service_info['UpdateTime']+self.out_time:
                kill_service_list.append(service_info_key)
            #暂时不重启, 检查服务队列的数据，是否正常，通过未返回结果的时间过长，来尝试重启服务
            # elif (len(service_info['TasksDict'])>0 or len(service_info['HandlingDict'])>0) and now_time>service_info['LastOverTime']+max(1800,3*self.out_time):  #有任务但没有回来
            #     reboot_service_list.append(service_info_key)

        for k in reboot_service_list:
            print(f'reboot service {k}')
            self.reboot_service(k)
        for k in kill_service_list:
            self.terminate_service(k)
            del self.service_dict[k]
        self.pub_status()

    def terminate_service(self,service=None):
        if service is not None:
            print ('terminate service ', service, time.strftime('%D_%H:%M:%S'))
            for p in self.service_dict[service]['ProcessList']:
                try:
                    kill_process(p)
                except OSError:
                    pass
        else:
            for service,vesion_info_dict in self.service_dict.items():
                print ('terminate service ', service, time.strftime('%D_%H:%M:%S'))
                for p in vesion_info_dict['ProcessList']:
                    try:
                        kill_process(p)
                    except OSError:
                        pass
                    # p.terminate()
    
    def update_system(self,system_info):
        self.terminate_service()
        # time.sleep(10)
        ##更新固件
        file_dict=system_info['Files']
        for file_name,data in file_dict.items():
            try:
                dir_name=os.path.dirname(file_name)
                if dir_name:
                    os.makedirs(dir_name,exist_ok=True)
                f=open(file_name,'wb')
                f.write(data)
                f.close()
            except:
                logging.error(f'file[{file_name}] cannot upgrade file !!!!!!!')
        cmd_list=system_info.get('Cmds')
        if cmd_list:
            for cmd in cmd_list:
                os.system(cmd)
        

    def unregister_service(self,msgip,service):
        if service in self.service_dict and msgip == self.service_dict[service]['RegisterIP']:
            print('unregister ',service)
            self.terminate_service(service)
            del self.service_dict[service]
            # time.sleep(2)
        return 0

    def register_service(self,service_name,msgip,service_info):
        if service_name in self.service_dict:
            force_restart=service_info.get('ForceRestart')
            register_ip=self.service_dict[service_name].get('RegisterIP')
            if not force_restart:
                return -12
            elif  register_ip !=msgip:
                return -11
            else:
                self.terminate_service(service=service_name)
        if not os.path.isdir('./zipmodule'):
            os.mkdir('./zipmodule')
        source_code = service_info.get('SourceCode')
        if source_code is not None:
            fname=f'zipmodule/{service_name}.zip'                
            f=open(fname,'wb')
            f.write(source_code)
            f.close()
        else:
            fname=None

        moduledata=service_info.get('ModuleData')
        if moduledata is not None:
            if 0 and service_info.get('ShareMemory'):
                if isinstance(moduledata,bytes): #解压
                    serializer.loads(moduledata)
                moduledata=shm_encode(moduledata)  
            else: #不共享,
                data_name=f'zipmodule/{service_name}.pkl'   #把数据文件保存到pkl文件里
                if os.path.isfile(data_name):
                    os.remove(data_name)
                if not isinstance(moduledata,bytes): #压
                    with open(data_name,'wb') as f: 
                        serializer.dump(moduledata,f,'pickle') 
                else:
                    with open(data_name,'wb') as f: 
                        f.write(moduledata) #如果不是字符串,用pickle 
                moduledata=data_name

        worker_num=min(service_info['WorkerNum'],self.max_process_num)
        queue1,queue2=create_queue_pair()
        cmd_arr=create_share_array('l',worker_num,lock=False) #不然可能比较慢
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
                    # 'SourceCode':service_info['SourceCode'],
                    'ModuleData':moduledata,
                    'ModuleFile':fname,
                }
        self.tmp_service_dict[service_name] = info_dict
        info_dict['ProcessList']=run_parallel(modulefile2server,list(range(worker_num)),args=(fname,info_dict['ModuleName'],queue1,queue2,cmd_arr,service_name,info_dict['ModuleData']),bjoin=False)
        print('register ',service_name)
        
        self.pub_status()
        return worker_num
       
#这个是一个现成的module变成工作服务，然后不接受客户注册服务。平时会把状态广播到信息中心
class CloudWorker(NodeWorkerManager):
    def __init__(self,module_name,
                   portid,master_server_addr,service_name=None,max_task_num=10000,module_data=None,
                   white_worker_ip_list=None,black_worker_ip_list=None,process_num=processor_num,out_time=600):
        worker_num=min(process_num,processor_num)
        if type(module_name)==type(pd):
            module_name=module_name.__name__
        if service_name is None:
            service_name=module_name
        self.service_name=service_name
        NodeWorkerManager.__init__(self,portid,master_server_addr,max_task_num,white_worker_ip_list,black_worker_ip_list,worker_num,out_time=out_time)
        self.support_register_mark=False
        msgip='127.0.0.1'
        service_info={'ModuleData':module_data,'WorkerNum':worker_num,'ModuleName':module_name}
        NodeWorkerManager.register_service(self,service_name,msgip,service_info)
        self.service_dict[service_name]=self.tmp_service_dict[service_name]
        self.tmp_service_dict.clear()
        self.pub_status()

    def check_service(self):
        #todo 检查服务队列的数据，是否正常，通过未返回结果的时间过长，来尝试重启服务
        service_info=self.service_dict[self.service_name]
        alive_count_num=sum([p.is_alive() for p in service_info['ProcessList']])
        print(' alive process: ',alive_count_num, time.strftime('%D_%H:%M:%S'))
        #发生过LastOverTime很久了,然后突然收到消息,系统会误判,过久
        if alive_count_num ==0: # or  (now_time>service_info['LastOverTime']+max(1800,3*self.out_time) and (len(service_info['TasksDict'])>0 or len(service_info['HandlingDict'])>0)):
            self.reboot_service(self.service_name)
        self.pub_status()

    def unregister_service(self,msgid,service=None):
        return 0

    def register_service(self,service_name,msgip,service_info):
        return -10

def calc_worker_performance(worker_info_dict):
    if not worker_info_dict:
        return
    info_df_list=[]
    for worker_dir,info_dict in worker_info_dict.items():
        df=pd.DataFrame(info_dict)
        if len(df)==0:
            df['EstimateRestTime']=[0]
            df['WorkerAddr']=[worker_dir]
        else:
            df['EstimateRestTime']=df['ConsumeTime']*(df['TaskNum']-df['OverNum'])/df['OverNum']
            df=df.sum(axis=0).to_frame().T
            df['WorkerAddr']=worker_dir
        info_df_list.append(df)
    info_df=pd.concat(info_df_list)
    info_df.sort_values('EstimateRestTime',inplace=True)
    return info_df

#这种是客户要把自己注册服务，自己发任务
class pipeline():
    def __int__(self):
        self.func_list=[]

    def put(self,func):
        self.func_list.append(func.__name__)

    def clear(self):
        self.func_list.clear()


class CloudClientSimple: #直接发送func,阻塞执行
    def __init__(self,master_queue_addr,service_name):
        querry_queue=Queue(master_queue_addr)
        self.service_name=service_name
        ret=querry_queue.put({'service_name':service_name},'QURREY_WORKER')
        if ret is None or len(ret)==0:
            raise Exception(f'{service_name} server offline ')
        worker_addr=list(ret.keys())[0]
        self.task_queue=Queue(worker_addr,service_name=service_name)
        # self.task_queue=MultiXQueue(self.worker_addr_list,service_name=self.service_name) 
    
    def put(self,func_name,*args,**kwargs):
        ret=self.task_queue.put({'FuncName':func_name,'Args':args,'KwArgs':kwargs})
        return ret['Result']


####只支持发任务,不支持注册
class CloudClient:
    def __init__(self,core_module,master_queue_addr,service_name=None,async_mode=0,serializer_type='pickle1',target_addr_list=None,black_addr_list=None,rebalence_num=24):
        self.master_queue_addr=master_queue_addr
        self.worker_addr_list=[]
        self.rebalence_num=rebalence_num
        self.target_addr_list=target_addr_list
        self.black_addr_list=black_addr_list
        self.local_ip=get_local_ip()
        self.core_module=core_module
        if self.core_module is not None:          #如果core_module is None ,还可以直接用put
            self.module_name=core_module.__name__
            if service_name is None :
                service_name=f'{core_module.__name__}_{self.local_ip}'
        self.service_name=service_name
        self.__uuid_set=set()
        self.put_msg_list=deque()
        if async_mode==1: #普通异步,同步发送,异步接收
            self.put=self.put_async
        elif async_mode==2: #流式异步
            self.put=self.put_and_get2  #支持一求,多应答,而且应答是一个生成器,迭代,就是一个结果要循环,其他模式多个应答会合成1条消息
        elif async_mode==3: #双异步,异步发送,异步接收,防止发送过多,抢占计算资源,发送过多,会先缓存起来
            self.put=self.put_async2

        else: #同步发送,同步接收
            self.put=self.put_and_get

        if self.core_module is not None:
            for func in get_func_from_module(core_module):
                self._func_wrapper(func)  

        self.check_update_time=0
        self.master_req=Queue(self.master_queue_addr,serializer_type=serializer_type)
        self.ret_msg_list=deque()
        #如果不注册,就用现有的计算服务
        self.worker_addr_list=[] #
        self.task_queue=MultiXQueue(self.worker_addr_list,service_name=self.service_name,serializer_type=serializer_type,rebalance_num=rebalence_num) 
        self.serializer_type=serializer_type
        self.timeout=600

    def get_worker_info(self,service_name=None,req=None,only_support_register=False):
        if req is None:
            req=self.master_req
        ret= req.put({'service_name':service_name,'only_support_register':only_support_register},'QURREY_WORKER',timeout=10)
        if ret is None:
            raise Exception(f'server of {self.master_queue_addr}  off line ')
        elif type(ret)==str:
            raise Exception(ret)
        elif type(ret)==int:
            raise Exception(error_map[ret])
        elif self.target_addr_list:
            new_dict={}
            for k,v in ret.items():
                for target in self.target_addr_list:
                    if target in k:  #如果有白名单，就只能在白名单里,当前是mark,即地址关键字,后面改成正则..
                        new_dict[k]=v
                        break
            ret=new_dict
        if len(ret)==0 and service_name is None:
            raise Exception(f' no worker on line {dt.datetime.now()}')
        return ret
        
    def _func_wrapper(self,func,replace=False):
        func_name=func.__name__
        print(func_name)
        str_func='''
def {0}(self,*args,**kwargs):
    return self.put('{0}',args,kwargs)
        '''.format(func_name)
        new_code=compile(str_func,"<string>","exec")
        new_func=types.FunctionType(new_code.co_consts[0],globals(),func_name)
        if func_name in self.__dict__ and (not replace):
            logging.error('{} func name is replaced '.format(func_name))
            return 
        self.__dict__[func_name]=types.MethodType(new_func,self)

    def put_async(self,func_name,args,kwargs):
        assert self.check_update()!=-1 , f'no worker of {self.service_name} !!!!'

        msg_dict={'FuncName':func_name,'Args':args,'KwArgs':kwargs}

        uuid_id=get_uuid()
        self.task_queue.put(msg_dict,msgid=uuid_id)
        self.__uuid_set.add(uuid_id)
        return uuid_id 
    
    def put_async2(self,func_name,args,kwargs):
        ret_list=self.recv(timeout=0)
        if ret_list:
            self.ret_msg_list.extend(ret_list)  

        msg_dict={'FuncName':func_name,'Args':args,'KwArgs':kwargs}

        uuid_id=get_uuid()
        if len(self.__uuid_set)>=len(self.worker_addr_list)*2*self.rebalence_num:
            self.put_msg_list.append((uuid_id,msg_dict))
        else:
            self.task_queue.put(msg_dict,msgid=uuid_id)
            self.__uuid_set.add(uuid_id)
        return uuid_id 

    def recv(self,timeout=None,max_num=20):
        if timeout is None:
            timeout=self.timeout
        assert self.check_update()!=-1 , f'no worker of {self.service_name} !!!!'
            
        ret_msg_dict=self.task_queue.recv(timeout,max_num=max_num)
        ret_list=deque()
        if ret_msg_dict is not None:
            for uuid_id ,msg in ret_msg_dict.items():
                if uuid_id in self.__uuid_set:  #set 判断 in 是最快的
                    self.__uuid_set.remove(uuid_id)
                    
                    errormsg= msg.get('ErrorMsg')
                    if errormsg:
                        logging.error(str(errormsg))
                    
                    result=msg.get('Result')
                    
                    ret_list.append((uuid_id ,result))  #变成迭代器
                else:
                    logging.error(str(uuid_id)+' not found !') #要区别接收到异常值和超时的区别
            if self.put_msg_list:#如果有缓存的未发送的任务,发送
                for i in range(min(len(ret_list),len(self.put_msg_list))):
                    uuid_id,msg_dict=self.put_msg_list.popleft()
                    self.task_queue.put(msg_dict,msgid=uuid_id)
                    self.__uuid_set.add(uuid_id)
            return ret_list
        
          
    def run_parallel(self,workfunc,parallel_arglist,args=(),kwargs={}):
        ret_dict={}
        uuid_list=[]
        func_name=workfunc.__name__
        for parg in parallel_arglist:
            new_args=(parg,)+args
            uuid=self.put(func_name,new_args,kwargs)
            uuid_list.append(uuid)
        for uuid,ret in self.get_results():
            ret_dict[uuid]=ret
        ret_list=[]
        for uuid in uuid_list:
            ret_list.append(ret_dict.get(uuid))
        return ret_list

    def run_pipe_line(self,pline,*args,**kwargs):
        return self.put(pline.get_func_list(),args,kwargs)

    def check_update(self,force=False):
        now=time.time()
        if self.worker_addr_list:
            if now<self.check_update_time+60 and not force:
                return 
        self.check_update_time=time.time()
        ####当有心跳时，代表自己维护代码，可以按心跳来判断当前的任务分配，如果没有心跳，只是负责发任务，可以通过自己检查外部的worker地址，看是否有变化，如果有就切
        #没心跳，所有工作节点，由信息中心公布
        info_dict=self.get_worker_info(self.service_name)
        if len(info_dict)==0:
            logging.error(f'No Worker of Service {self.service_name} ,please register service')
            return -1
        else:
            addr_list=list(info_dict.keys())
            if set(addr_list)!=set(self.worker_addr_list):
                if self.worker_addr_list: 
                    info_df=self.task_queue.status_info_df
                    recent_list=info_df['Addr'][info_df['LastRecvTime']>now-2*self.timeout].to_list()
                    self.worker_addr_list=list(set(addr_list)|set(recent_list))
                else:
                    self.worker_addr_list=addr_list

                self.task_queue.update_addr_list(self.worker_addr_list)
            return 0

    def get_results(self,recv_msg_num=None,timeout=None):
        resend_counter=0
        all_rest_msg_num=len(self.__uuid_set)+len(self.ret_msg_list)+len(self.put_msg_list)
        if recv_msg_num is None:
            recv_msg_num=all_rest_msg_num
        rest_count=min(all_rest_msg_num,recv_msg_num)

        while rest_count>0:
            if not self.ret_msg_list:
                self.ret_msg_list=self.recv(timeout,max_num=20)
                rest_msg_num=len(self.__uuid_set)+len(self.put_msg_list)
                print(' rest count',rest_msg_num, time.strftime('%D_%H:%M:%S'))
                if self.ret_msg_list is None: #timeout ,resend taskinfo
                    self.ret_msg_list=deque()
                    resend_counter+=1
                    if resend_counter%3==1: # 第一次只要过期就重发,后面每隔3次过期才重发
                        self.task_queue.resend()
                    if resend_counter>4:  #最多重复发2次
                        raise Exception('连续3次接收超时 ')
                else:
                    resend_counter=0

            if self.ret_msg_list: 
                uuid_id,result=self.ret_msg_list.popleft()
                rest_count-=1
                yield uuid_id,result 

    #接收msgid对应的结果,可能是很多个结果
    def get_flow_results(self,msgid,timeout=None):
        if timeout is None:
            timeout=self.timeout
        return self.task_queue.recv_flow(msgid,timeout)

    def put_and_get(self,func_name,args,kwargs):
        msg_id=self.put_async(func_name,args,kwargs)
        ret_dict=self.get_results()
        for mid ,msg in ret_dict:
            if mid == msg_id:
                return msg

    #由于是同时分布接收消息,无法重试,只能在使用者发现循环最后一条消息的sendmore是True,来判断是超时了
    #这里只能重新执行,新的msgid,重新接收,而且只能在这份函数执行完成,才可以
    # for msg in put_and_get2:
    def put_and_get2(self,func_name,args,kwargs):
        msg_id=self.put_async(func_name,args,kwargs)
        return self.get_flow_results(msg_id)
            
    def clear(self):
        assert self.check_update()!=-1 , f'no worker of {self.service_name} !!!!'
        self.__uuid_set.clear()
        self.task_queue.cancel()

    def pub_cmd(self,cmd_code,wait_time=250,addr_list=None):
        self.check_update()
        if addr_list is None:
            addr_list=self.worker_addr_list
        if addr_list:
            req=SyncQueue(addr_list,self.service_name,serializer_type=self.serializer_type)
            cmd_msg={'WaitTime':wait_time,'CmdCode':cmd_code}
            req.multiput(cmd_msg,'Cmd',timeout=wait_time+50)

####支持自己注册服务
class CloudClientUDF(CloudClient):
    def __init__(self,core_module,master_queue_addr,service_name=None,async_mode=0,serializer_type='pickle1',target_addr_list=None,black_addr_list=None):
        CloudClient.__init__(self,core_module,master_queue_addr,service_name,async_mode,serializer_type,target_addr_list,black_addr_list)
        self.update_mark=False
        self.worker_addr_list_back=[]
        self.heart_beat_thread=None
        self.heart_beat_mark=False

    def dump_func(self,source_dir_list):
        str_module=None
        bio=BytesIO()
        make_pyzip(source_dir_list,bio)
        str_module=bio.getvalue()
        return str_module

    def join(self):
        if self.heart_beat_thread is not None:
            self.heart_beat_thread.join()

    def run_heart_beat(self,register_data,target_node_num,heart_beat_time):
        self.heart_beat_mark=True
        self.worker_addr_list_back=self.worker_addr_list[:]

        heart_beat_req=SyncQueue(self.worker_addr_list_back,self.service_name,serializer_type='pickle1')
        master_req2=Queue(self.master_queue_addr,serializer_type='pickle1')   #新线程里用新req

        def register_service(addr,register_data):  #只留300s,如果md过大,导致超时,将无法使用 
            #如果复用heart_beat_req ,有发生卡住
            req=Queue(addr,self.service_name,serializer_type='pickle1')
            ret=req.put(register_data,'Register',big_data_mark=True,timeout=100)

            time.sleep(1)
            if ret in (-11,-12):#重复注册
                ret=1
            elif ret is None:
                ret=-6
            if ret<0:
                logging.error(f'{error_map[ret]},{addr} Register Version Failure !')
            else:
                print(f'register service {self.service_name} sucessfull in {addr}')  
            return ret
        offline_counter_dict={}
        while self.heart_beat_mark:
            if self.worker_addr_list_back:
                ret_dict=heart_beat_req.multiput(None,'HeartBeat',timeout=heart_beat_time)
                print(self.worker_addr_list_back,'heart beat',dt.datetime.now())
            else:
                ret_dict=None
            update_mark=False
            if ret_dict is not None:  #减的逻辑
                for addr in self.worker_addr_list_back:
                    heart_ret = ret_dict.get(addr)
                    if heart_ret is None:  #断链次数
                        print(f'{addr} off line')
                        if addr in offline_counter_dict:
                            offline_counter_dict[addr]+=1
                        else:
                            offline_counter_dict[addr]=1
                        if offline_counter_dict[addr]>=3: #确认下线,删除
                            update_mark=True
                            self.worker_addr_list_back.remove(addr) 
                            del offline_counter_dict[addr]
                            logging.error(f'{addr} off line')
                        continue
                    offline_counter_dict[addr]=0
                    if heart_ret<0: 
                        print(addr,error_map[heart_ret])
                        if heart_ret==-1: # 服务没了 try again
                            ret=register_service(addr,register_data)
                            if ret<0:
                                print(error_map[ret])

            if len(self.worker_addr_list_back)<target_node_num:  #增的逻辑
                try:
                    time.sleep(2)
                    worker_info_dict=self.get_worker_info(req=master_req2,only_support_register=True)
                except:
                    traceback.print_exc()
                    time.sleep(1)
                    continue
                new_num=target_node_num-len(self.worker_addr_list_back)
                df=calc_worker_performance(worker_info_dict)
                
                addr_list=df['WorkerAddr'].to_list()
                i=0
                for addr in addr_list:
                    if addr not in self.worker_addr_list_back:
                        heart_beat_req.new_queue_end([addr])
                        ret=register_service(addr,register_data)
                        if ret>0:
                            update_mark=True
                            self.worker_addr_list_back.append(addr)  #可添加,有更新
                            print(f'add {addr}')
                            i+=1
                            if i==new_num:
                                break
                        else:
                            heart_beat_req.del_queue_end([addr])

            if  update_mark: #如果无新的就不更新,继续等
                heart_beat_req.update_addr_list(self.worker_addr_list_back)  #更新新的地址
                print('当前节点: ',self.worker_addr_list_back)
                self.update_mark=True
                print('update !!!!!')
            time.sleep(2) 
       
    def register(self,extensions,target_node_num=1,node_addr_list=None,node_worker_num=8,heart_beat_time=60,module_data=None,timeout=None,share_memory=False):
        if self.heart_beat_thread is None:
            if node_addr_list is not None:
                self.target_addr_list=node_addr_list
            worker_info_dict=self.get_worker_info(self.service_name)
            if  worker_info_dict:
                self.unregister(list(worker_info_dict.keys()))
                #try again
                for i in range(8):
                    time.sleep(2)
                    worker_info_dict=self.get_worker_info(self.service_name)
                    if not worker_info_dict:
                        break
                    elif i==7:
                        raise Exception(f'service {self.service_name} is already exist in {worker_info_dict.keys()} !, change your service name or just use those services ')

            self.worker_addr_list=[]
            source_code=self.dump_func(extensions)
            msg_dict={'Service':self.service_name,
                        'SourceCode':source_code,
                        'ModuleName':self.module_name,
                        'WorkerNum':node_worker_num,
                        'ShareMemory':share_memory,
                        }
            if module_data is not None:
                module_data=serializer.dumps(module_data,'pickle1',compress=True)  #防止module data 过大,压缩一下.
                msg_dict['ModuleData']=module_data
            print('Register Start')
            self.heart_beat_thread=Thread(target=self.run_heart_beat,args=(msg_dict,target_node_num,heart_beat_time))
            self.heart_beat_thread.deamon=True
            self.heart_beat_thread.start()
            if timeout is None:
                timeout=100*target_node_num
            for i in range(timeout):#只留300s,如果md过大,导致注册超时超时,将无法使用
                time.sleep(1)
                if self.update_mark: #更新完成
                    print('Register Success')
                    self.check_update(force=True)
                    break
   
            if not self.update_mark :
                self.close()
                raise Exception('Register Service Wrong !!!!')

    def unregister(self,addr_list=None):
        if addr_list is None:
            addr_list=self.worker_addr_list
        if addr_list:
            req=SyncQueue(addr_list,self.service_name)
            req.multiput(None,'UnRegister',timeout=20)

    def check_update(self,force=False):
        now=time.time()
        if now<self.check_update_time+60 and not force:
            return 
        ####当有心跳时，代表自己维护代码，可以按心跳来判断当前的任务分配，如果没有心跳，只是负责发任务，可以通过自己检查外部的worker地址，看是否有变化，如果有就切
        if self.heart_beat_thread is not None and self.update_mark:
            self.worker_addr_list=self.worker_addr_list_back[:]
            self.task_queue.update_addr_list(self.worker_addr_list)
        self.check_update_time=time.time()

    def close(self):
        if self.heart_beat_thread is not None:
            self.heart_beat_mark=False
            self.join()
            self.unregister()
            self.heart_beat_thread=None  



    
