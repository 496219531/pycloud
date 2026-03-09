from multiprocessing import Process,get_context
from threading import Thread,Lock
from multiprocessing import (Queue,Array,cpu_count)
import uuid
from traceback import print_exc

def get_cpu_count():
    return cpu_count()


class Pool(object):
    def __init__(self,work_func,process_num=1,pre_func=None):
        self.process_num=process_num
        self.work_func=work_func
        self.pre_func=pre_func
        self.qin,self.qout=create_queue_pair()
        self.task_id_list=[]
        self.plist=run_work_parallel(self.qin,self.qout,work_func,process_num,pre_func)

    def apply_async(self,*args,**kwargs):
        uuid_id=str(uuid.uuid1())
        self.qin.put([uuid_id,args,kwargs])
        self.task_id_list.append(uuid_id)
        return uuid_id

    def get_results(self,recv_msg_num=None,timeout=3600):
        ret_dict={}
        if recv_msg_num is None:
            recv_msg_num=len(self.task_id_list)
        recv_msg_num=min(len(self.task_id_list),recv_msg_num)
        rest_count=recv_msg_num
        while rest_count>0:
            try:
                a=self.qout.get(True,timeout)
                if a[0] in self.task_id_list:
                    rest_count-=1
                    ret_dict[a[0]]=a[1]
                    self.task_id_list.remove(a[0])
            except:
                pass
        return ret_dict

    def apply(self,*args,**kwargs):
        uuid_id=str(uuid.uuid1())
        self.qin.put([uuid_id,args,kwargs])
        try:
            a=self.qout.get(True,1000)
            return a[1]
        except:
            pass

    def close(self):
        for i in range(self.process_num):
            self.qin.put('exit')

    def join(self):
        for p in self.plist:
            p.join()

    def terminate(self):
        for p in self.plist:
            p.terminate()

#spawn 会在启动的进程时,重新加载最新的模块,这样远程更新计算包时,可以更方便
def run_parallel(workfunc,parallel_arglist,args=None,kwargs=None,bjoin=True,daemon=True,method='spawn'):
    plist=[]

    if method is not None:
        ctx=get_context(method)
        _process=ctx.Process
    else:
        _process=Process
    if args is None:
        args=tuple()
    if kwargs is None:
        kwargs={}
    if type(parallel_arglist)==int:
        for pid in range(parallel_arglist):
            p=_process(target=workfunc,args=args,kwargs=kwargs)
            p.daemon=daemon
            p.start()
            plist.append(p)
    else:
        for pid ,parg in enumerate(parallel_arglist):
            new_args=(parg,)+args
            p=_process(target=workfunc,args=new_args,kwargs=kwargs)
            p.daemon=True
            p.start()
            plist.append(p)
    if bjoin:
        for p in plist:
            p.join()
            p.terminate()
    return plist

def create_queue_pair(method='spawn'):
    if method is not None:
        ctx=get_context(method)
        _queue=ctx.Queue
    else:
        _queue=Queue
    queue_out=_queue()
    queue_in=_queue()
    return queue_out,queue_in

def create_share_array(type,size,lock=False,method='spawn'):
    if method is not None:
        ctx=get_context(method)
        _Array=ctx.Array
    else:
        _Array=Array
    array=_Array(type,size,lock=lock)
    return array


def run_task(queue_out,queue_in,task_list):
    for task in task_list:
        uuid_id=str(uuid.uuid1())
        queue_out.put([uuid_id,task])
    ret_list=[]
    for task in task_list:
        ret=queue_in.get()
        ret_list.append(ret[1])
    return ret_list

def run_work(queue_in,queue_out,func,pre_func=None):
    if pre_func is not None:
        pre_func()
    while 1:
        try:
            a=queue_in.get()
            if a=='exit':
                return
            workid,args,kwargs=a
            ret=func(*args,**kwargs)
            queue_out.put((workid,ret))
        except:
            print_exc()

def end_task(plist):
    for p in plist:
        if p.is_alive():
            p.terminate()

def run_work_parallel(queue_in,queue_out,func,workernum,pre_func=None):
    if workernum>0:
        return run_parallel(run_work,workernum,args=(queue_in,queue_out,func,pre_func),bjoin=False)
    else:
        t=Thread(target=run_work,args=(queue_in,queue_out,func,pre_func))  #if worknum is illegel ,turn process to thread for debug
        return [t]

def run_parallel_by_thread(workfunc,parallel_arglist,args=()):
    plist=[]
    ret_dict={}
    for pid ,parg in enumerate(parallel_arglist):
        ret_dict[parg]=None
        new_args=(parg,)+args
        p=Thread(target=lambda :ret_dict.update({parg:workfunc(*new_args)}))
        p.start()
        plist.append(p)
    for p in plist:
        p.join()
    return ret_dict

def run_parallel_by_thread2(task_dict):
    plist=[]
    ret_dict={}
    for k ,(f,args) in enumerate(task_dict):
        ret_dict[k]=None
        p=Thread(target=lambda :ret_dict.update({k:f(*args)}))
        p.start()
        plist.append(p)
    for p in plist:
        p.join()
    return ret_dict

def _func_wrapper(func,args,queue):
    queue.put((args[0],func(*args)))

def run_parallel_by_process(workfunc,parallel_arglist,args=()):
    plist=[]
    ret_dict={}
    queue=Queue()
    for pid ,parg in enumerate(parallel_arglist):
        ret_dict[parg]=None
        new_args=(parg,)+args
        p=Process(target=_func_wrapper,args=(workfunc,new_args,queue))
        p.start()
        plist.append(p)
    rest_num=len(parallel_arglist)
    for p in plist:
        p.join()
    try:
        for i in range(rest_num):
            k,v=queue.get()
            ret_dict[k]=v
    except:
        pass #
    
    return ret_dict

def _func_wrapper2(func,k,args,queue):
    queue.put((k,func(*args)))
    
def run_parallel_by_process2(task_dict):
    plist=[]
    ret_dict={}
    queue=Queue()
    for k ,(f,args) in enumerate(task_dict):
        ret_dict[k]=None
        p=Process(target=_func_wrapper2,args=(f,k,args,queue))
        p.start()
        plist.append(p)
    for p in plist:
        p.join()
    rest_num=len(task_dict)
    try:
        for i in range(rest_num):
            k,v=queue.get()
            ret_dict[k]=v
    except:
        pass #
    return ret_dict