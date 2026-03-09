
from collections import defaultdict,OrderedDict
from .serialize_api import Serializer
import uuid
import zmq
import numpy as np,pandas as pd
import time, sys,os
import traceback
import socket
import random

import datetime as dt
from queue import Empty

from .log1 import LOG
from .parallel import run_parallel,create_queue_pair,create_share_array

logging=LOG()

ctx=zmq.Context() #linux下进程不安全.....
processor_num=8

serializer=Serializer()

error_map={
    -1: ' no service ',
    -2: ' msg_id is already in Queue',
    -3: " msgtype wrong",
    -4: ' no msg left',
    -5: ' msg structure illegel',
    -6: 'other error',
    -7: 'last cmd is running ',
    -8: 'error in loads msg',
    -9: 'error in dumps msg',
    -10: 'server not support register',
    -11: 'force restart failure,ip  illegel ',
    -12: 'register failure, register duplicated ',
    -13: 'register failure ,error in import module',
}

def get_local_ip2():
    # myname = socket.getfqdn(socket.gethostname())
    myname = socket.gethostname()
    # myname = socket.getfqdn()
    # print(myname)
    myaddr = socket.gethostbyname(myname)
    return myaddr

def get_local_ip():
    s = socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
    try:
        s.connect(('10.255.255.255', 1))
        ip = s.getsockname()[0]
    except:
        ip=get_local_ip2()
    finally:
        s.close()
    return ip

def single_bind_port(port):
    s = socket.socket(socket.AF_INET,socket.SOCK_STREAM)
    ip=''
    try:
        port=int(port)
        s.bind((ip,port))
        return s
    except:
        print('port is used')

def net_is_used(port, ip):
    s = socket.socket(socket.AF_INET,socket.SOCK_STREAM)
    try:
        s.connect((ip,port))
        s.shutdown(2)
        print('%s:%d is used' % (ip,port))
        return True
    except Exception as e:
        print('%s:%d is unused' % (ip,port))
        return False

def get_random_port(ip,min_port=1000,max_port=99999,max_tries=100):
    while max_tries>0:
        port=random.randrange(min_port,max_port)
        if not net_is_used(port,ip):
            break
        max_tries-=1
    if max_tries>0:
        return port
    else:
        return 

def get_order_port(ip,min_port=1000,max_port=99999):
    port=min_port
    while max_port>port:
        port+=1
        if not net_is_used(port,ip):
            break
    if port<max_port:
        return port
    else:
        return 

def get_uuid():
    return str(uuid.uuid1()).encode()
# 
#消息格式:   [addr, ,msgid,[消息体],str_msg]  除了地址外,就是消息id了,地址和id都是明文,防止str_msg解压出错,无法识别消息ID,如果有消息体,放中间
#           
#
#
#RouterServer 是可以注册服务的中转服务,worker注册,客户发任务,不管理worker
class RouterServer:
    def __init__(self,worker_addr,client_addr,max_task_num=10000,white_worker_ip_list=None,black_worker_ip_list=None,out_time=30):
        self.out_queue_addr=client_addr
        self.inner_queue_addr=worker_addr
        self.max_task_num=max_task_num
        self.service_dict={}
        self.white_worker_ip_list=white_worker_ip_list
        self.black_worker_ip_list=black_worker_ip_list
        self.rep_end = Manager(self.out_queue_addr,self.inner_queue_addr)
        self.sync_pub_end = StatusPub(self.master_server_addr)

        self.out_time=out_time


    def check_service(self):
        #todo 检查服务队列的数据，是否正常，通过未返回结果的时间过长，来尝试重启服务
        now_time=time.time()
        kill_service_list=[]
        for service_info_key,service_info in self.service_dict.items():
            if now_time>service_info['UpdateTime']+self.out_time:
                kill_service_list.append(service_info_key)
        for k in kill_service_list:
            del self.service_dict[k]

    def unregister_service(self,msgip,service=None):
        if service in self.service_dict:
            del self.service_dict[service]
    #
    def register_service(self,service_name,msgip,service_info):
        if service_name in self.service_dict:
            register_ip=self.service_dict[service_name]['RegisterIP']
            if register_ip !=msgip:
                return 

        info_dict = {'UpdateTime':time.time(),
                    'RegisterIP':msgip,
                    'TasksDict': {},
                    'HandlingDict':{},
                    'LastOverTime':time.time(),
                    'ConsumeTime':0,
                    'OverNum': 0, 
                    'TaskNum': 0 }
        self.service_dict[service_name] = info_dict

    def update_system(self,system_info):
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

    def run(self):
        t_sync = 0
        t_flush = 0
        t_wait = 0
        t_recv=0
        while 1:
            msg_dict=self.rep_end.recv(1)
            try: 
                if ret is not None:
                    try:
                        t_recv=time.time()
                        msgtype = msg_dict['MsgType']
                        service_name = msg_dict.get('Service')
                        msg_ip = msg_dict.get('SenderIP')
                        msg = msg_dict.get('Msg')
                        if service_name not in self.service_dict :
                            if msgtype=='Register':
                                self.register_service(service_name,msg_ip,msg)
                                self.rep_end.reply(0)
                            else:
                                self.rep_end.reply(-1)
                        else:
                            info_dict = self.service_dict[service_name]
                            task_dict = info_dict['TasksDict']
                            handing_dict=info_dict['HandlingDict']

                            if msgtype=='GETMSG':
                                if task_dict:
                                    print(service_name,msgtype,msg_ip) 
                                    mid=next(iter(task_dict))
                                    ret,stype,addr=task_dict.pop(mid)
                                    self.rep_end.reply([mid,ret])
                                    handing_dict[mid]=(ret,stype,addr,time.time())
                                else:
                                    self.rep_end.reply(-4)
                            elif msgtype=='RETMSG':
                                self.rep_end.reply(0)
                                ret_msg_id,retmsg=msg
                                if ret_msg_id in handing_dict:
                                    print(service_name,msgtype,msg_ip) 
                                    now_time=time.time()
                                    ret,old_stype,old_addr,begin_time=handing_dict.pop(ret_msg_id)
                                    info_dict['ConsumeTime']+=now_time-begin_time
                                    info_dict['LastOverTime']=now_time
                                    self.rep_end.reply(retmsg,addr=old_addr,serializer_type=old_stype)
                                    info_dict['OverNum']+=1

                            elif msgtype=='PUTMSG':
                                stype=self.rep_end.get_msg_serializer_type()
                                info_dict['UpdateTime']=time.time()
                                msg_id = self.rep_end.get_msg_id()
                                addr = self.rep_end.get_msg_addr()
                                async_mark=msg_dict.get('AsyncMark')
                                if async_mark is None:
                                    async_mark=True
                                
                                if msg_id in task_dict:
                                    self.rep_end.reply(-2)
                                else:
                                    print(service_name,msgtype,msg_ip) 
                                    task_dict[msg_id]=(msg,stype,addr)
                                    if not async_mark:
                                        self.rep_end.reply(0)
                                    info_dict['TaskNum']+=1
                                    if len(task_dict)>self.max_task_num :
                                        #todo 把后面的消息缓存到本地
                                        logging.info('warning!!!!!! the tasks number {} is more than {}'.format(len(task_dict),self.max_num))
                            
                            elif msgtype=='CANCEL':
                                print(service_name,msgtype,msg_ip) 
                                async_mark=msg_dict.get('AsyncMark')
                                if async_mark is None:
                                    async_mark=True
                                cancel_msgid_list=msg
                                del_num=0
                                if cancel_msgid_list:
                                    for mid in cancel_msgid_list:
                                        if mid in task_dict:
                                            del task_dict[mid]
                                            del_num+=1
                                else:
                                    for mid in list(task_dict.keys()):
                                        if msg_ip==task_dict[mid]['SendIP']:
                                            del task_dict[mid]
                                            del_num+=1
                                info_dict['TaskNum']-=del_num                          
                                if not async_mark:
                                    self.rep_end.reply(0)
                                
                            elif msgtype=='Register':
                                self.register_service(service_name,msg_ip,msg)
                                self.rep_end.reply(0)

                            elif msgtype=='UnRegister':
                                self.unregister_service(msg_ip,service_name)
                                self.rep_end.reply(0)

                            elif msgtype=='HeartBeat':
                                info_dict['UpdateTime']=time.time()
                                self.rep_end.reply(0)

                            elif msgtype=='UpdateSys':
                                self.update_system(msg)
                                self.rep_end.reply(0)

                            elif msgtype in self.extra_key_dict:
                                ret=self.extra_key_dict[msgtype](msg)
                                self.rep_end.reply(ret)
                            else:
                                self.rep_end.reply(-3)
                    except:
                        e=traceback.format_exc()
                        print(e)
                        self.rep_end.reply(-6)
                else:
                    if time.time() > t_wait + 60:
                        print('waitting for msg   .....')
                        t_wait=time.time()
                    if time.time()>t_recv+60:
                        time.sleep(1)
                t = time.time()
                if t>t_sync+4:
                    t_sync=t
                    self.check_service()
                if t > t_flush + 10:
                    t_flush = t
                    sys.stdout.flush()
            except:
                traceback.print_exc()
#####用于回答,收到请求后,要判断请求的序列化类型,回答时要按这个类型回答
class Manager:
    def __init__(self,*queue_addr_list):

        self.queue_addr_list=queue_addr_list
        self.rep_end = ctx.socket(zmq.XREP)
        for queue_addr in self.queue_addr_list:
            self.rep_end.bind(queue_addr)
        self.rep_end.set_hwm(1000000)
        self.rep_end.setsockopt(zmq.LINGER,0)
        self.poller = zmq.Poller()
        self.poller.register(self.rep_end, zmq.POLLIN)
        self.last_msg_addr=None
        self.last_serializer_type=None

    def get_msg_addr(self):
        return self.last_msg_addr

    def get_msg_serializer_type(self):
        return self.last_serializer_type

    def get_msg_id(self):
        return self.last_msg_addr[-1]

    def split_recv_msgs(self,msgs):
        for i ,m in enumerate(msgs):
            if m==b'':
                return msgs[:i+2],msgs[i+1],msgs[i+2:]  #addr 要添加msgid,方便
        print('x') 
        return None

    def recv(self,timeout=300):     
        a=dict(self.poller.poll(timeout*1000))
        if a.get(self.rep_end)==zmq.POLLIN:
            rmsgs=self.rep_end.recv_multipart()
            addr,msg_id,msg_list=self.split_recv_msgs(rmsgs)  #
            self.last_msg_addr=addr
            try:
                msg,stype=serializer.loads(msg_list[-1],False)        #只解压最后一条,最后一条是消息头,不同版本pickle可能出问题，要异常处理 
                self.last_serializer_type=stype   
                if 'Msg'  not in  msg and len(msg_list)>1:
                    msg['Msg']=msg_list[-2]                 
                return msg
            except:
                self.reply(-8,serializer_type='pickle1')     #编码错误一律用json ,防止解码再次失败

    def recvs(self,timeout=300,max_num=1):
        msg_pair_list=[]
        if timeout>0:
            a=dict(self.poller.poll(timeout*1000))
            if a.get(self.rep_end)!=zmq.POLLIN:
                return 
        self.last_msg_addr=None
        for i in range(max_num):
            try:
                rmsgs=self.rep_end.recv_multipart(zmq.DONTWAIT)
                addr,msgid,msg_list=self.split_recv_msgs(rmsgs)  #
                msg=msg_list[-1]
                try:
                    msg,stype=serializer.loads(msg,False)
                    if 'Msg'  not in  msg and len(msg_list)>1:
                        msg['Msg']=msg_list[-2]
                    msg_pair_list.append((msg,stype,msgid,addr))
                except :
                    logging.error()
                    self.reply(-8,addr=addr,serializer_type='pickle1')                       
            except:
                break
        if msg_pair_list:
            return msg_pair_list

    def reply(self,ret,addr=None,serializer_type=None):
        if addr is None:
            addr=self.last_msg_addr
            self.last_msg_addr=None
        if addr is None:
            print('no address to reply ')
            return 
        else:
            if serializer_type is None:
                serializer_type=self.last_serializer_type
            try:
                if not isinstance(ret,bytes):
                    ret=serializer.dumps(ret,serializer_type) 
            except:
                logging.error()
                ret=serializer.dumps(-9,'pickle1')
            msg=addr+[ret]
            self.rep_end.send_multipart(msg)
    

#####用于回答,一问一答,收到请求后,要判断请求的序列化类型,回答时要按这个类型回答
class Reply:
    def __init__(self,*queue_addr_list):
        self.queue_addr_list=queue_addr_list
        self.rep_end = ctx.socket(zmq.REP)
        for queue_addr in self.queue_addr_list:
            self.rep_end.bind(queue_addr)
        self.rep_end.set_hwm(1000000)
        self.rep_end.setsockopt(zmq.LINGER,0)
        self.poller = zmq.Poller()
        self.poller.register(self.rep_end, zmq.POLLIN)
        self.last_msg_addr=None
        self.last_serializer_type=None

    def get_msg_addr(self):
        return self.last_msg_addr

    def get_msg_serializer_type(self):
        return self.last_serializer_type

    def get_msg_id(self):
        return self.last_msg_addr[-1]

    def split_recv_msgs(self,msgs):
        for i ,m in enumerate(msgs):
            if m==b'':
                return msgs[:i+2],msgs[i+1],msgs[i+2:]  #addr 要添加msgid,方便
        print('x') 
        return None

    def recv(self,timeout=300):     
        a=dict(self.poller.poll(timeout*1000))
        if a.get(self.rep_end)==zmq.POLLIN:
            rmsgs=self.rep_end.recv_multipart()
            addr,msg_id,msg_list=self.split_recv_msgs(rmsgs)  #
            self.last_msg_addr=addr
            try:
                msg,stype=serializer.loads(msg_list[-1],False)        #只解压最后一条,最后一条是消息头,不同版本pickle可能出问题，要异常处理 
                self.last_serializer_type=stype   
                if 'Msg'  not in  msg and len(msg_list)>1:
                    msg['Msg']=msg_list[-2]  
                self.reply(0,serializer_type=stype)               
                return msg
            except:
                self.reply(-8,serializer_type='pickle1')     #编码错误一律用json ,防止解码再次失败

    def recvs(self,timeout=300,max_num=1):
        msg_pair_list=[]
        if timeout>0:
            a=dict(self.poller.poll(timeout*1000))
            if a.get(self.rep_end)!=zmq.POLLIN:
                return 
        self.last_msg_addr=None
        for i in range(max_num):
            try:
                rmsgs=self.rep_end.recv_multipart(zmq.DONTWAIT)
                addr,msgid,msg_list=self.split_recv_msgs(rmsgs)  #
                msg=msg_list[-1]
                try:
                    msg,stype=serializer.loads(msg,False)
                    if 'Msg'  not in  msg and len(msg_list)>1:
                        msg['Msg']=msg_list[-2]
                    self.reply(0,addr=addr,serializer_type=stype)
                    msg_pair_list.append((msg,stype,msgid,addr))
                except :
                    logging.error()
                    self.reply(-8,addr=addr,serializer_type='pickle1')                       
            except:
                break
        if msg_pair_list:
            return msg_pair_list

    def reply(self,ret,addr=None,serializer_type=None):
        if addr is None:
            addr=self.last_msg_addr
            self.last_msg_addr=None
        if addr is None:
            print('no address to reply ')
            return 
        else:
            if serializer_type is None:
                serializer_type=self.last_serializer_type
            try:
                if not isinstance(ret,bytes):
                    ret=serializer.dumps(ret,serializer_type) 
            except:
                logging.error()
                ret=serializer.dumps(-9,'pickle1')
            msg=addr+[ret]
            self.rep_end.send_multipart(msg)

###一问一答对应,只连一个地址
class Queue:
    def __init__(self,queue_addr,service_name=None,serializer_type='pickle1'):
        self.queue_addr=queue_addr # compatible for old service
        self.req=ctx.socket(zmq.REQ)
        self.req.setsockopt(zmq.LINGER,0)
        self.req.connect(queue_addr)
        self.service_name=service_name
        self.local_ip=get_local_ip()
        self.poller = zmq.Poller()
        self.poller.register(self.req, zmq.POLLIN)
        self.sleep_interval=0.5
        self.serializer_type=serializer_type

    def send(self,msg_list,timeout=300):
        try:
            self.req.send_multipart(msg_list)
            a=dict(self.poller.poll(timeout*1000))
            if a.get(self.req)==zmq.POLLIN:
                rmsg=self.req.recv_multipart()[-1]
                try:
                    return serializer.loads(rmsg)
                except:
                    logging.error()
                    return rmsg
            else:
                print('wait out of time ,trying reconnect',self.service_name, time.strftime('%D_%H:%M:%S'))
                self.req.setsockopt(zmq.LINGER,0)
                self.req.close()
                self.poller.unregister(self.req)
                time.sleep(2)
                self.req=ctx.socket(zmq.REQ)
                self.req.setsockopt(zmq.LINGER,0)
                self.req.connect(self.queue_addr)
                self.poller.register(self.req, zmq.POLLIN)
                return
        except:
            logging.error()

    def put(self,msg,msgtype='PUTMSG',timeout=300,msg_id=None,big_data_mark=False,**kwargs): # 
        msg_dict={'MsgType':msgtype,'SenderIP':self.local_ip}
        if self.service_name:
            msg_dict['Service']=self.service_name
        msg_dict.update(kwargs)
        if msg_id is None:
            msg_id=get_uuid()
        if big_data_mark:
            str_msg_head=serializer.dumps(msg_dict,self.serializer_type)
            if isinstance(msg,bytes):
                str_msg=msg
            else:
                str_msg=serializer.dumps(msg,self.serializer_type)
            msg_list=[msg_id,str_msg,str_msg_head]
        else:
            msg_dict['Msg']=msg
            str_msg=serializer.dumps(msg_dict,self.serializer_type)
            msg_list=[msg_id,str_msg]
        return self.send(msg_list,timeout)

    def get(self,timeout=300,**kwargs):
        return self.put(None,msgtype='GETMSG',timeout=timeout,**kwargs)

    def cancel(self,msgid_list=None,msgtype='CANCEL',timeout=300):
        # msg_head_dict={'MsgType':msgtype,'Channel':self.channel,'SenderIP':self.local_ip,'Cancel_MsgID_list':msgid_list}
        # strmsghead=serializer.dumps(msg_head_dict,self.serializer_type)
        self.put(msgid_list,msgtype='CANCEL' ,timeout=timeout)
#
#
#多问多答,只连一个地址
class XQueue:
    def __init__(self,queue_addr,service_name=None,serializer_type='pickle1'):
        self.queue_addr=queue_addr # compatible for old service
        self.__xreq=ctx.socket(zmq.XREQ)
        self.__xreq.set_hwm(100000)
        self.__xreq.setsockopt(zmq.LINGER,0)
        self.__xreq.connect(self.queue_addr)
        self.service_name=service_name
        self.local_ip=get_local_ip()
        self.poller = zmq.Poller()
        self.poller.register(self.__xreq, zmq.POLLIN)
        self.serializer_type=serializer_type

    def send(self,msg_list):
        try:
            self.__xreq.send_multipart([b'']+msg_list)
        except:
            print(msg_list)
            logging.error()

    def put(self,msg,msgtype='PUTMSG',msgid=None,big_data_mark=False,**kwargs): # priority 1-9  bigger ,better
        msg_dict={'MsgType':msgtype,'SenderIP':self.local_ip}
        if msg is not None:
            msg_dict['Msg']=msg
        if self.service_name:
            msg_dict['Service']=self.service_name
        msg_dict.update(kwargs)
        if msgid is None:
            msgid=get_uuid()
        if big_data_mark:
            str_msg_head=serializer.dumps(msg_dict,self.serializer_type)
            if isinstance(msg,bytes):
                str_msg=msg
            else:
                str_msg=serializer.dumps(msg,self.serializer_type)
            msg_list=[msgid,str_msg,str_msg_head]
        else:
            msg_dict['Msg']=msg
            str_msg_head=serializer.dumps(msg_dict,self.serializer_type)
            msg_list=[msgid,str_msg_head]
        return self.send(msg_list)
    
    def recv(self,timeout=300):
        try:
            a=dict(self.poller.poll(timeout*1000))
            if a.get(self.__xreq)==zmq.POLLIN:
                strmsg=self.__xreq.recv_multipart()[-1]
                rmsg=serializer.loads(strmsg)
                return rmsg
        except Exception as e:
            logging.error()
            return {'RawData':strmsg,'ErrorMsg':str(e)}

    def recvs(self,timeout=300,maxnum=100):
        try:
            a=dict(self.poller.poll(timeout*1000))
            if a.get(self.__xreq)==zmq.POLLIN:
                msg_list=[]
                ret_list=[]
                for i in range(maxnum):
                    try: #直到取不到数据，一次取净
                        strmsg=self.req.recv_multipart(zmq.DONTWAIT)[-1]
                        msg_list.append(strmsg)
                    except:
                        break
                for strmsg in msg_list:
                    try:
                        rmsg=serializer.loads(strmsg)
                    except Exception as e:
                        logging.error()
                        rmsg={'RawData':rmsg,'ErrorMsg':str(e)}
                    ret_list.append(rmsg)
                return ret_list 
        except:
            logging.error()

####
#一问一答 ,负责同步,同时连多个地址,可同时问答,可负载平衡
class SyncQueue:
    def __init__(self,queue_addr_list,service_name=None,serializer_type='pickle1'):
        self.queue_addr_list=[]
        self.poller = zmq.Poller()
        self.queue_info_dict={}
        self.xreq2addr={}
        self.new_queue_end(queue_addr_list)
        self.service_name=service_name
        self.local_ip=get_local_ip()
        self.last_check_time=time.time()
        self.serializer_type=serializer_type

    def put(self,msg,msgtype='PUTMSG',addr=None,timeout=300,**kwargs): # priority 1-9  bigger ,better
        if addr is None:
            min_time=0
            min_addr=None
            for _addr,v in self.queue_info_dict.items():
                if -v['SendTime']<min_time:
                    min_time=-v['SendTime']
                    min_addr=_addr
            addr=min_addr

        info_dict=self.queue_info_dict.get(addr)
        if info_dict is None:
            return

        msg_dict={'MsgType':msgtype,'SenderIP':self.local_ip}
        if msg is not None:
            msg_dict['Msg']=msg
        if self.service_name:
            msg_dict['Service']=self.service_name
        msg_dict.update(kwargs)
        req=info_dict['QueueEnd']
        msg_id=get_uuid()
        str_msg=serializer.dumps(msg_dict,self.serializer_type)
        info_dict['SendTime']=time.time()
        req.send_multipart([msg_id,str_msg])
        a=dict(self.poller.poll(timeout*1000))
        if a.get(req)==zmq.POLLIN:
            rmsg=req.recv_multipart()[-1]
            return serializer.loads(rmsg)
        else:
            print('wait out of time ,trying reconnect ',self.service_name, time.strftime('%D_%H:%M:%S'))
            self.poller.unregister(req)            
            del self.xreq2addr[req]
            req.setsockopt(zmq.LINGER,0)
            req.close()
            time.sleep(1)
            req=ctx.socket(zmq.REQ)
            req.setsockopt(zmq.LINGER,0)
            req.connect(addr)
            self.xreq2addr[req]=addr
            self.poller.register(req, zmq.POLLIN)
            info_dict['QueueEnd']=req
            return   

    def multiput(self,msg,msgtype='PUTMSG',timeout=300,**kwargs): # priority 1-9  bigger ,better
        if not self.queue_addr_list:
            print(' no avalible address,please update ')
            return
        msg_dict={'MsgType':msgtype,'SenderIP':self.local_ip}
        if msg is not None:
            msg_dict['Msg']=msg
        if self.service_name:
            msg_dict['Service']=self.service_name
        msg_dict.update(kwargs)
        msg_id=get_uuid()
        str_msg=serializer.dumps(msg_dict,self.serializer_type)
        for addr ,info_dict in self.queue_info_dict.items():
            req=info_dict['QueueEnd'] 
            info_dict['SendTime']=time.time()
            req.send_multipart([msg_id,str_msg])

        ret_dict={}
        full_num=len(self.queue_addr_list)

        for i in range(timeout):
            a=dict(self.poller.poll(1000))
            for req ,v in a.items():
                msg=req.recv_multipart()[-1]
                addr=self.xreq2addr[req]
                ret_dict[addr]=serializer.loads(msg)
            if len(ret_dict)==full_num:
                return ret_dict

        for addr in self.queue_addr_list:
            if addr not in ret_dict: 
                info_dict=self.queue_info_dict.pop(addr)
                req=info_dict['QueueEnd']
                self.poller.unregister(req)
                del self.xreq2addr[req]
                req.setsockopt(zmq.LINGER,0)
                req.close()
                req = ctx.socket(zmq.REQ)
                req.setsockopt(zmq.LINGER,0)
                
                req.connect(addr)
                self.poller.register(req, zmq.POLLIN)
                self.queue_info_dict[addr]={'QueueEnd':req,'SendTime':time.time()}
                self.xreq2addr[req]=addr
        print('multiput out of time')
        return ret_dict

    def update_addr_list(self,new_addr_list):
        del_list=list(set(self.queue_addr_list)-set(new_addr_list))
        self.del_queue_end(del_addr_list=del_list)
        self.new_queue_end(new_addr_list)

    def del_queue_end(self,del_addr_list):
        if not del_addr_list :
            return 
        for del_addr in del_addr_list:
            info_dict=self.queue_info_dict.pop(del_addr)
            req=info_dict['QueueEnd']
            self.poller.unregister(req)
            req.setsockopt(zmq.LINGER,0)
            req.close()
            self.queue_addr_list.remove(del_addr)
        self.xreq2addr=dict((adict['QueueEnd'],addr) for addr,adict in self.queue_info_dict.items())

    def new_queue_end(self,queue_addr_list):
        queue_addr_list=list(set(queue_addr_list)-set(self.queue_addr_list))
        if not queue_addr_list:
            return
        for addr in queue_addr_list:
            req = ctx.socket(zmq.REQ)
            req.setsockopt(zmq.LINGER,0)
            
            req.connect(addr)
            self.poller.register(req, zmq.POLLIN)
            self.queue_info_dict[addr]={'QueueEnd':req,'SendTime':time.time()}
            self.xreq2addr[req]=addr
            self.queue_addr_list.append(addr)

#多问多答 ,同时连多个地址,不可同时问答,可负载平衡
class MultiXQueue:
    def __init__(self,queue_addr_list=None,service_name=None,rebalance_num=None,serializer_type='pickle1'):
        self.queue_addr_list={}
        if queue_addr_list is None:
            queue_addr_list=[]
        self.poller = zmq.Poller()
        self.status_info_df=None
        self.xreq2addr={}
        self.new_queue_end(queue_addr_list)
        self.service_name=service_name
        self.local_ip=get_local_ip()
        self.last_check_time=time.time()
        self.check_inteval=60
        self.last_recv_time=time.time()
        self.rebalance_num=rebalance_num
        if rebalance_num is not None:
            self.rebalance_num=max(2*processor_num,rebalance_num)
        self.serializer_type=serializer_type
        self._tmp_recv_dict=defaultdict(list)
        
    def del_queue_end(self,del_id_list=None,del_addr_list=None):
        rest_msg_dict={}
        if del_id_list is None:
            del_id_list=[self.queue_addr_list.index(del_addr) for del_addr in del_addr_list if del_addr in self.queue_addr_list]
        if not del_id_list :
            return rest_msg_dict
        for del_id in del_id_list:
            xreq=self.status_info_df.loc[del_id,'Xreq']
            self.poller.unregister(xreq)
            xreq.setsockopt(zmq.LINGER,0)
            xreq.close()
            rest_msg_dict.update(self.status_info_df.loc[del_id,'RestMsgDict'])
        self.status_info_df=self.status_info_df[~self.status_info_df.index.isin(del_id_list)]
        tmp_index=range(len(self.status_info_df))
        self.status_info_df.index=tmp_index
        self.queue_addr_list=self.status_info_df.Addr.to_list()
        self.xreq2addr=dict(zip(self.status_info_df.loc[:,'Xreq'],tmp_index))
        return rest_msg_dict

    def new_queue_end(self,queue_addr_list):
        queue_addr_list=list(set(queue_addr_list)-set(self.queue_addr_list))
        if not queue_addr_list:
            return
        status_info_df=pd.DataFrame(np.ones((len(queue_addr_list),3),dtype=int),
                                    columns=['RecvNum','SendNum','Status'],
                                    copy=False)
        status_info_df['LastRecvTime']=time.time()
        status_info_df['Addr']=queue_addr_list
        xreq_list=[]
        tmp_dict_list=[]
        for i, addr in enumerate(queue_addr_list):
            xreq = ctx.socket(zmq.XREQ)
            xreq.set_hwm(100000)
            xreq.setsockopt(zmq.LINGER,0)
            xreq.connect(addr)
            self.poller.register(xreq, zmq.POLLIN)
            tmp_dict_list.append(OrderedDict())
            xreq_list.append(xreq)
        status_info_df['RestMsgDict']=tmp_dict_list
        status_info_df['Xreq']=xreq_list
        if self.status_info_df is None:
            self.status_info_df=status_info_df
        else:
            self.status_info_df=pd.concat([self.status_info_df,status_info_df])
        tmp_index=range(len(self.status_info_df))
        self.status_info_df.index=tmp_index
        self.queue_addr_list=self.status_info_df.Addr.to_list()
        self.xreq2addr=dict(zip(self.status_info_df.loc[:,'Xreq'],tmp_index))

    def put(self,msg,msgtype='PUTMSG',msgid=None,addr_id=None,addr=None,big_data_mark=True,**kwargs): # priority 1-9  bigger ,better
        msg_dict={'MsgType':msgtype,'SenderIP':self.local_ip}
        if msgid is None:
            msgid=get_uuid()

        if self.service_name:
            msg_dict['Service']=self.service_name
        msg_dict.update(kwargs)
        if big_data_mark:
            str_msg_head=serializer.dumps(msg_dict,self.serializer_type)
            if isinstance(msg,bytes):
                str_msg=msg
            else:
                str_msg=serializer.dumps(msg,self.serializer_type)
            msg_list=[msgid,str_msg,str_msg_head]
        else:
            msg_dict['Msg']=msg
            str_msg_head=serializer.dumps(msg_dict,self.serializer_type)
            msg_list=[msgid,str_msg_head]

        self.send(msg_list,addr_id,addr)
        return msgid
    
    def send(self,msg_list,addr_id=None,addr=None):
        if addr_id is None:
            if addr is not None and addr in self.queue_addr_list:
                addr_id =self.queue_addr_list.index(addr)
            else:
                if self.status_info_df is not None:
                    addr_id=(self.status_info_df.SendNum-self.status_info_df.RecvNum).argmin()
        
        rest_msg_dict=self.status_info_df.loc[addr_id,'RestMsgDict']
        self.status_info_df.loc[addr_id,'SendNum']+=1
        msg_id=msg_list[0]
        rest_msg_dict[msg_id]=msg_list 
        self.status_info_df.loc[addr_id,'Xreq'].send_multipart([b'']+msg_list)

    def check_task_balance(self):  
        #规则要改简单些,即只把未完成的任务分给那些已完成的机器上
        if self.rebalance_num is None:
            return
        t=time.time()
        if t<self.last_check_time+self.check_inteval:
            return
        self.last_check_time=t

        rest_num_series=self.status_info_df.RestMsgDict.apply(len)
        
        empty_series=rest_num_series[rest_num_series<processor_num]
        if empty_series.empty:
            return 
        resend_series=rest_num_series[rest_num_series>self.rebalance_num]
        if resend_series.empty:
            self.check_inteval=60 # 没有超过balance_num的结点,恢复60S
            return
        self.check_inteval=1 #一旦触发重新分配,下次检查时间间隔变成5S
        cancel_dict=defaultdict(list)
        send_dict=defaultdict(list)
        while 1:
            
            max_index=resend_series.index[resend_series.argmax()]
            resend_series[max_index]-=1

            max_rest_dict=self.status_info_df.loc[max_index,'RestMsgDict']
            msgid,msg_list=max_rest_dict.popitem()  
            if msgid in self._tmp_recv_dict:
                max_rest_dict[msgid]=msg_list   #重新放回去
                # msgid in _tmp_recv_dict 是流式,这种不平衡,把它放到最前       
                max_rest_dict.move_to_end(msgid,last=False)
                continue
            else:
                min_index=empty_series.index[empty_series.argmin()]
                empty_series[min_index]+=1
                cancel_dict[max_index].append(msgid)
                send_dict[min_index].append(msg_list)

            resend_series=resend_series[resend_series>self.rebalance_num//2]
            if resend_series.empty:
                break
            empty_series=empty_series[empty_series<self.rebalance_num//2]
            if empty_series.empty:
                break

        if not cancel_dict:
            return

        print('adjust !!!!!!!!!!!!!',rest_num_series,self.queue_addr_list)
        for addr_id ,msgid_list in cancel_dict.items():
            print(f'cancel task in {self.queue_addr_list[addr_id]}, cancel num = {len(msgid_list)} ')
            self.cancel(msgid_list,addr_id)

        for addr_id ,msg_list_list in send_dict.items():
            print(f'adjust to {self.queue_addr_list[addr_id]}, adjust task num = {len(msg_list_list)} ')
            for msg_list in msg_list_list:
                self.send(msg_list,addr_id)

    def recv_flow(self,scr_msgid,timeout=300):#一个消息，多条回复,流式应答
        try:
            addrid=None
            while 1:
                a=dict(self.poller.poll(timeout*1000)) #等待的时候
                if not a:
                    break
                for xreq,v in a.items():
                    if v==zmq.POLLIN:
                        while 1:
                            try: #直到取不到数据，一次取净
                                strmsg_list=xreq.recv_multipart(zmq.DONTWAIT)
                                msgid,strmsg=strmsg_list[-2:]
                                addrid=self.xreq2addr.get(xreq)
                                if msgid == scr_msgid:
                                    try:
                                        msg=serializer.loads(strmsg)
                                        send_more_mark=msg.get('SendMore') #如果这个标志True，代表消息是分配发过来的
                                        self.status_info_df.loc[addrid,'RecvNum']+=1
                                        self.status_info_df.loc[addrid,'LastRecvTime']=time.time()
                                        if 'ErrorMsg' in msg:
                                            print(msg['ErrorMsg'])
                                        yield msg.get('Result')
                                        if not send_more_mark:
                                            rest_dict=self.status_info_df.loc[addrid,'RestMsgDict']
                                            if msgid in rest_dict:
                                                del rest_dict[msgid]
                                            return
                                    except Exception as e:
                                        logging.error()
                                        rest_dict=self.status_info_df.loc[addrid,'RestMsgDict']
                                        if msgid in rest_dict:
                                            del rest_dict[msgid]
                                        return
                            except:
                                break
            #超时后,清理收尾
            if addrid is None:
                for rest_dict in self.status_info_df[:,'RestMsgDict']:
                    if scr_msgid in rest_dict:
                        del rest_dict[msgid]
                        break
            else:
                rest_dict=self.status_info_df.loc[addrid,'RestMsgDict']
                if scr_msgid in rest_dict:
                    del rest_dict[msgid]
            print('wait out of time ', time.strftime('%D_%H:%M:%S'))
            #整体超时,一旦超时，怎么办，换msgid，
        except:
            logging.error()
                     
    def recv(self,timeout=300,max_num=20):
        try:
            msg_dict={}

            a=dict(self.poller.poll(timeout*1000)) #等待的时候，每1秒检查一次
            if a:
                for xreq,v in a.items():
                    if v==zmq.POLLIN:
                        addrid=self.xreq2addr.get(xreq)
                        for j in range(max_num):
                            try: #直到取不到数据，一次取净
                                strmsg_list=xreq.recv_multipart(zmq.DONTWAIT)
                                print(f'recv from {self.queue_addr_list[addrid]}')
                                msgid,strmsg=strmsg_list[-2:]
                                try:
                                    if b'cancel_' in msgid:
                                        continue
                                    rmsg_dict=serializer.loads(strmsg)
                                    if type(rmsg_dict) is not dict:
                                        if rmsg_dict in error_map:
                                            error_id= rmsg_dict
                                            emsg=error_map[error_id]
                                            msg={'ErrorMsg':emsg}
                                            time.sleep(1)   #有错误,不要太快
                                        else:
                                            msg={'Result':rmsg_dict}
                                    else:
                                        msg=rmsg_dict
                                except Exception as e:
                                    logging.error()
                                    msg={'RawData':strmsg  ,'ErrorMsg': str(e)}
                                if 'ErrorMsg' in msg:
                                    logging.error(msg['ErrorMsg'])
                                send_more_mark=msg.get('SendMore') #如果这个标志True，代表消息是分配发过来的
                                self.status_info_df.loc[addrid,'RecvNum']+=1
                                self.status_info_df.loc[addrid,'LastRecvTime']=time.time()
                                rest_dict=self.status_info_df.loc[addrid,'RestMsgDict']
                                if msgid in rest_dict:
                                    if not send_more_mark:
                                        if msgid in self._tmp_recv_dict:
                                            tmp_list=self._tmp_recv_dict.pop(msgid)
                                            tmp_list.append(msg.get('Result'))
                                            msg['Result']=tmp_list
                                            
                                        msg_dict[msgid]=msg
                                        del rest_dict[msgid]
                                    else:
                                        sn=msg.get('SN')  #消息序列号从1开始,应该是要保持顺序的
                                        print('SN',sn)
                                        tmp_list=self._tmp_recv_dict[msgid]
                                        tmp_list.append(msg.get('Result'))
                                        if len(tmp_list)!=sn:
                                            logging.error(f'消息ID {msgid} 分块的消息序号不连续,消息SN为 ',sn,len(tmp_list)) #怕有重复,以防万一
                                else:
                                    logging.warning(f'msgid {msgid} invalid in {self.queue_addr_list[addrid]}')            
                            except:
                                break  #取不到数据就结束
                #只要收到了消息,不论消息是否合法,都不返回空None,可以反问空字典
                self.check_task_balance()
                self.last_recv_time=time.time()
                return msg_dict
            elif timeout>0:
                self.check_task_balance()
                print('wait out of time ', time.strftime('%D_%H:%M:%S'))
                #超时反回None
            #整体超时
        except:
            logging.error()
            return {}

    def cancel(self,msgid_list=None,addr_id=None,addr=None):
        rest_msg_dict={}
        if addr_id is None and addr is not None and addr in self.queue_addr_list:
            addr_id=self.queue_addr_list.index(addr)
        if addr_id is None : 
            addr_id_list=range(len(self.queue_addr_list))
        else:
            addr_id_list=[addr_id]
        for addr_id in addr_id_list:
            rest_dict=self.status_info_df.loc[addr_id,'RestMsgDict']
            if msgid_list is not None:
                del_id_list=[]
                for msg_id in msgid_list:
                    if msg_id in rest_dict:
                        del_id_list.append(msg_id)
                        msg=rest_dict.pop(msg_id)
                        rest_msg_dict[msg_id]=msg
                if del_id_list:   
                    msgid=b'cancel_'+get_uuid()
                    msg_dict={'MsgType':'CANCEL','Service':self.service_name,'SenderIP':self.local_ip,'Msg':del_id_list}
                    str_msg=serializer.dumps(msg_dict,self.serializer_type)
                    self.status_info_df.loc[addr_id,'Xreq'].send_multipart([b'',msgid,str_msg])
            else:
                rest_msg_dict.update(rest_dict)
                rest_dict.clear()
                msgid=b'cancel_'+get_uuid()
                msg_dict={'MsgType':'CANCEL','Service':self.service_name,'SenderIP':self.local_ip,'Msg':None}
                str_msg=serializer.dumps(msg_dict,self.serializer_type)
                self.status_info_df.loc[addr_id,'Xreq'].send_multipart([b'',msgid,str_msg])
        return rest_msg_dict

    def resend(self,addr_id=None,addr=None):
        #re_send 时候要清掉self._temp_recv_dict,
        self._tmp_recv_dict.clear()
        if addr_id is None and addr is not None and addr in self.queue_addr_list:
            addr_id=self.queue_addr_list.index(addr)
        if addr_id is not None: 
            addr_id_list=[addr_id]
        else:
            addr_id_list=range(len(self.queue_addr_list))
        for addr_id in addr_id_list:
            rest_dict=self.cancel(addr_id=addr_id)
            for msgid,msg_list in rest_dict.items():
                self.send(msg_list)
        
    def update_addr_list(self,new_addr_list):
        self.new_queue_end(new_addr_list)
        del_list=list(set(self.queue_addr_list)-set(new_addr_list))
        if del_list:
            print('delete node :',del_list)
            rest_dict=self.del_queue_end(del_addr_list=del_list)
        
            for mid,msg_list in rest_dict.items():
                self.send(msg_list)

class StatusPub:
    def __init__(self,queue_addr):
        self.queue_addr=queue_addr # compatible for old service
        # self.pub=context.socket(zmq.PUSH)

        self.pub=ctx.socket(zmq.PUB)
        self.pub.setsockopt(zmq.LINGER,0)
        self.pub.connect(queue_addr)
        self.local_ip=get_local_ip()

    def send(self,msg):
        str_msg=serializer.dumps(msg)
        self.pub.send(str_msg)
        
class StatusSub:
    def __init__(self,queue_addr,filter_mark=b''):
        self.queue_addr=queue_addr # compatible for old service
        self.req=ctx.socket(zmq.SUB)
        self.req.setsockopt(zmq.LINGER,0)
        # self.req=context.socket(zmq.PULL)
        self.req.bind(queue_addr)
        self.req.setsockopt(zmq.SUBSCRIBE,filter_mark)
        self.poller = zmq.Poller()
        self.poller.register(self.req, zmq.POLLIN)
        self.sleep_interval=0.5

    def recvs(self,timeout=300,max_num=100):
        if timeout>0:
            a=dict(self.poller.poll(timeout*1000))
            if a.get(self.req)!=zmq.POLLIN:
                return
        msg_list=[]
        for i in range(max_num):
            try: #直到取不到数据，一次取净
                strmsg=self.req.recv(zmq.DONTWAIT)
                rmsg=serializer.loads(strmsg)
                msg_list.append(rmsg)
            except:
                break
        if msg_list:
            return msg_list 

    def recv(self,timeout=300):
        a=dict(self.poller.poll(timeout*1000))
        if a.get(self.req)==zmq.POLLIN:
            strmsg=self.req.recv(zmq.DONTWAIT)
            rmsg=serializer.loads(strmsg)
            return rmsg

class TaskSender:
    def __init__(self,push_addr,check_num=100,max_task_num=100000,serializer_type='pickle1'):    
        self.queue=Queue(push_addr,serializer_type=serializer_type)
        self.check_num=check_num
        self.check_uuid_list=[]
        self.max_task_num=max_task_num

    def send_task(self,msg,uuid_id=None,big_data_mark=False,retry_times=3):
        if uuid_id is None:
            uuid_id=get_uuid()
        for i in range(retry_times): 
            ret=self.queue.put(msg,'SendTask',msg_id=uuid_id,big_data_mark=big_data_mark)
            if ret is not None:
                if len(self.check_uuid_list)>self.max_task_num:
                    self.check_uuid_list=self.check_uuid_list[-self.max_task_num//2:]
                self.check_uuid_list.append(uuid_id)
                return uuid_id

    def check_done(self,uuid_list=None):
        if uuid_list is None:
            uuid_list=self.check_uuid_list
        elif not isinstance(uuid_list,list):
                uuid_list=[uuid_list]
        ret=self.queue.put(uuid_list,'CheckDone')
        return ret

    def wait_for_done(self,check_interval=30):
        check_num_limit=max(len(self.check_uuid_list)//10,self.check_num)
        check_num=self.check_num
        while 1:
            ret=self.check_done(self.check_uuid_list[:check_num])
            if ret:
                self.check_uuid_list=self.check_uuid_list[check_num:] 
                if not self.check_uuid_list:
                    print('task done!!!')
                    break               
                check_num+=self.check_num
                check_num= max(check_num,check_num_limit)
            else:
                check_num=self.check_num
                print('waitting for done', time.strftime('%D_%H:%M:%S'))
                time.sleep(check_interval)

def run_func(func,queue1,queue2):
    while 1:
        try:
            mid,msg=queue1.get() 
            try:
                if isinstance(msg,bytes):
                    try:
                        msg=serializer.loads(msg)
                    except:
                        pass
                func(msg)
            except:
                logging.error()
            queue2.put(mid)
        except:
            logging.error()


class TaskWorker:
    def __init__(self,addr,handle_func):
        self.addr=addr
        self.queue1,self.queue2=create_queue_pair()
        self.handle_func=handle_func
        self.manage=Manager(self.addr)

    def run(self,worker_num):
        uuid_set_unsaved=set()
        msgnum=0
        t_print=time.time()
        recv_time=t_print
        run_parallel(run_func,worker_num,args=(self.handle_func,self.queue1,self.queue2),bjoin=False)
        while 1:
            try:    
                ret_id=None
                for i in range(30):
                    try:
                        ret_id=self.queue2.get_nowait() 
                        print('taskid:',ret_id,' is over')
                        if ret_id in uuid_set_unsaved:
                            uuid_set_unsaved.remove(ret_id)
                    except Empty:
                        break

                msg_dict_list=self.manage.recvs(timeout=0,max_num=30)
            
                if msg_dict_list is not None:
                    for  tmp in msg_dict_list:
                        addr=None
                        try:
                            msg_dict=tmp[0]
                            addr=tmp[-1]
                            stype=tmp[1]
                            if msg_dict['MsgType']=='SendTask':
                                mid=tmp[-2]
                                if mid not in uuid_set_unsaved:
                                    uuid_set_unsaved.add(mid)
                                    msgnum+=1
                                    self.queue1.put([mid,msg_dict['Msg']])
                                self.manage.reply(0,addr,serializer_type=stype)
                                
                            elif msg_dict['MsgType']=='CheckDone':
                                check_list=msg_dict['Msg']
                                b_done=True
                                for uuid_id in check_list:
                                    if uuid_id in uuid_set_unsaved:
                                        b_done=False
                                        print(uuid_id,'unsaved!')
                                        break
                                if b_done:
                                    print('task_id: ',check_list[-3:],'...','all over')
                                self.manage.reply(b_done,addr,serializer_type=stype)
                        except:
                            if addr is not None:
                                self.manage.reply(-6,addr,serializer_type='pickle1')
                            logging.error()
                    if msgnum%100==0 and msgnum>0:
                        print('!!!!!!!!!!!!!!!!!!!!!!!!!,recv msg num [{}],rest num [{}]'.format(msgnum,len(uuid_set_unsaved)), time.strftime('%D_%H:%M:%S'))
 
                if ret_id is None and msg_dict_list is None: 
                    t=time.time()
                    if t>t_print+60:
                        t_print=t
                        print('!!!!!!!!!!!!!!!!!!!!!!!!!,recv msg num [{}],rest num [{}]'.format(msgnum,len(uuid_set_unsaved)), time.strftime('%D_%H:%M:%S'))
                    if t>30+recv_time:
                        time.sleep(0.1)
                else:
                    recv_time=time.time()
            except:
                logging.error()


if __name__=='__main__':
    d={'abc':range(100),'bcd':range(2,102),'e':'12B'}
    df=pd.DataFrame(d)
    df.set_index('abc',inplace=True)
    
    df['abc']=df.index.values
    df['dt']=df.abc.astype('<M8[ns]',copy=False)
    a=serializer.dumps(df,'json1')
    with open('aa.txt','wb') as f:
        f.write(a)
    
    with open('aa.txt','rb') as f:
        a=f.read()
    b=serializer.loads(a)
    print(a,b)