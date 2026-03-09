import time, sys,os
import pickle
import types
import zipfile
from importlib import import_module
from multiprocessing import Array

import traceback
from .socket_api import serializer
from .share_memory_api import decode as shm_decode
from . import socket_api
import copy
from .log1 import LOG
logging=LOG()


cmd_ret_map={
    1:'测试功能模块是否正常import',
    0:'完成',
    -1:'运行失败',
    -2:' module未定义__execute_cmd__函数',
    -3:'模块未正常import',
}

def import_module_by_name(module_name,module_data=None):
    module=None
    sub_module_name_list=module_name.split('.')
    for i in range(len(sub_module_name_list)):
        tmp_module_name='.'.join(sub_module_name_list[i:])  #先全部长度进行尝试,再逐步减小
        try:
            module=import_module(tmp_module_name)
            if module_data is not None :  #数据会先保存在pkl文件里,需要先读出来
                if isinstance(module_data,dict):
                    module_data=shm_decode(module_data)
                elif os.path.isfile(module_data):
                    with open(module_data,'rb') as f:
                        module_data=serializer.load(f)
                       
                if '__init_data__' in module.__dict__:   #如果——init——data———函数存在，md会作为它的入参，被调用
                    module.__dict__['__init_data__'](module_data)
                elif type(module_data) is dict:     
                    for k,v in module_data.items():   #把module—data里的k，v变成module的全局变量名k和相应值v
                        setattr(module,k,v)
                module_data=None
            break
        except ModuleNotFoundError:
            module=f'{tmp_module_name} not found ' #这种情况过滤掉
        except:
            error_msg=traceback.format_exc()
            module=error_msg ##### if import error ,errormsg 利用module 变量传达到发请求的客户端
            # print(tmp_module_name,'', error_msg,time.strftime('%D_%H:%M:%S'))
            break
    return module

platform=sys.platform

if platform[:3]=='win':
    def kill_process(p):
        os.system(f'taskkill /pid {p.pid} -f')
        p.join()
else:
    def kill_process(p):
        os.system(f'kill -s 9 {p.pid} ')
        p.join()

def make_pyc_zip(source_dir_list, output_filename):
    with zipfile.PyZipFile(output_filename, 'w') as zipf:
        for source_dir in source_dir_list:
            try:
                zipf.writepy(source_dir)
            except:
                traceback.print_exc()

def make_pyzip(source_dir_list, output_filename):
    with zipfile.ZipFile(output_filename, 'w') as zipf:
        for source_dir in source_dir_list:
            try:
                if os.path.isfile(source_dir):
                    zipf.write(source_dir, arcname=os.path.basename(source_dir))
                else:
                    subPath = source_dir.replace(os.path.basename(source_dir), '')
                    for root, dirs, files in os.walk(source_dir, topdown=False):
                        for file in files:
                            arcname = os.path.join(root.replace(subPath,'') , file)
                            zipf.write(os.path.join(root, file), arcname=arcname)
                        if '__init__.py' not in files:
                            init_file=os.path.join(root,'__init__.py')
                            arcname = init_file.replace(subPath,'') 
                            with open(init_file,'w') as f:
                                f.write(f"print('add {init_file}')")
                            zipf.write(init_file,arcname=arcname)
            except:
                traceback.print_exc()

def get_func_from_module(module):
    func_list=[]
    # module_name=module.__name__
    for varname,var in module.__dict__.items():
        if varname[0]=='_':
            continue
        try:
            if hasattr(var,'__module__') and callable(var) and type(var)!=type: #and var.__module__==module_name 必须是module自己定义的函数,不是类
                if var.__name__ =='<lambda>':
                    var.__name__=varname
                func_list.append(var)
        except:
            traceback.print_exc()
    return func_list

def module2server(process_id,core_module,queue1,queue2,cmd_arr,service_name,**kwargs):
    import_mark=not isinstance(core_module,str)  # ## if module is str ,means import module error  
    __check__=None
    if import_mark:
        function_list=[f.__name__ for f in get_func_from_module(core_module)]
        if '__check__' in core_module.__dict__:
            __check__=core_module.__check__
    else:
        logging.error(core_module)
    t0=time.time()
    cmd_code=cmd_arr[process_id]  # [0] :cmd code ,[1] : status  ask 0,reply 1
    #流式任务列表
    task_flow_list=list()
    recv_time=time.time()
    
    while 1:
        #处理命令任务
        try:
            if cmd_code==1:  #测试是否正常import ,后续可以实现类似心跳功能,汇报特殊情况
                if import_mark:
                    cmd_arr[process_id]=0
                else:
                    cmd_arr[process_id]=-3 
            elif cmd_code>1: #有任务
                if '__execute_cmd__' in core_module.__dict__:  #所有结点对应的共同任务处理函数
                    ret_code=core_module.__execute_cmd__(cmd_code)
                else:
                    ret_code=-1
                cmd_arr[process_id]=ret_code
            if __check__ is not None:  #可以提供__check__函数来负责module的按需更新
                __check__()
            
            if not import_mark: #未导入正确,不接收任务
                continue
        except:
            logging.error()

        # 处理外界消息
        try:
            t1=time.time()
            if t1>t0+10:
                t0=t1
                sys.stdout.flush() 
            try: 
                stype=None
                except_mark=False
                msgid=None
                msgid,msg_dict=queue1.get_nowait()
                recv_time=time.time()
                if isinstance(msg_dict,bytes):
                    msg_dict,stype=serializer.loads(msg_dict,False)   #需要自己压解压 
            except:
                if msgid is not None:
                    error_msg=traceback.format_exc()
                    logging.error(error_msg)
                    msg_dict={'ErrorMsg':error_msg}
                    msg_dict=serializer.dumps(msg_dict,'pickle1')
                    queue2.put_nowait([msgid,-1,msg_dict])   #  put_nowait  与 put 的区别是 queue 满了之后,put_nowait会引发full异常,而put会等待,他们内部都是多线程异步发送的
                    # time.sleep(5)  #大意外减速 ,减速放在client 端,不能放在server端
                elif not task_flow_list and recv_time+30<t1:
                    time.sleep(0.1)

                except_mark=True

            if not except_mark :
                ret_status=1
                func_list=msg_dict.get('FuncName')
                print(func_list)
                if type(func_list) is str:
                    rest_func_list=[]
                    func_name=func_list
                else:
                    rest_func_list=func_list[1:]   #pip line  ,f1(args,kwargs)|f2|f3|f4|....
                    func_name=func_list[0]

                if func_name not in function_list:
                    func=None
                    ret_status=-2
                    msg_dict['ErrorMsg']='Function [{}] invalidable in {}, module function list : [{}]  '.format(func_name,service_name,function_list)
                    queue2.put_nowait([msgid,ret_status,msg_dict])
                else:
                    try:
                        func= core_module.__dict__[func_name]
                        args=msg_dict.pop('Args')
                        kwargs=msg_dict.pop('KwArgs')
                        result=func(*args,**kwargs)
                        for f_name in rest_func_list:
                            func= core_module.__dict__[f_name]
                            result=func(result)    
                    except :
                        error_msg=traceback.format_exc()
                        logging.error(error_msg)
                        ret_status=-3
                        result = None
                        msg_dict['ErrorMsg']=error_msg
                        # time.sleep(2)  #如果错误让快速结束,要让其sleep 2s ,以防止其狂消费任务
                    if isinstance(result,types.GeneratorType): #如果结果是一个生成器,分批次发送 
                        try:
                            ret=next(result)
                        except StopIteration:
                            ret=None
                        task_flow_list.append([result,ret,1,msg_dict,msgid,stype])
                    else:
                        msg_dict['Result']=result
                        if stype is not None:
                            msg_dict=serializer.dumps(msg_dict,stype)
                        queue2.put_nowait([msgid,ret_status,msg_dict])
        except:
            error_msg=traceback.format_exc()
            logging.error(error_msg)
            if msgid is not None:
                ret_status=-4
                if isinstance(msg_dict,dict):
                    if 'SendMore' in msg_dict:
                        msg_dict['SendMore']=False
                    msg_dict['ErrorMsg']=error_msg
                else:
                    msg_dict={'ErrorMsg':error_msg}
                queue2.put_nowait([msgid,ret_status,msg_dict])
        # 处理流式任务,流式任务并行一替一个的执行,保证不堵塞
        try:
            last_ret=None
            delete_list=[]
            for result_info in task_flow_list:   #
                result,last_ret,sn,msg_dict,msgid,stype=result_info
                msg_dict['Result']=last_ret
                
                msg_dict['SN']=sn
                
                try:
                    ret=next(result)
                    ret_status=2
                    send_more_mark=True
                    result_info[1]=ret
                    result_info[2]=sn+1
                except StopIteration:    
                    ret=None
                    ret_status=1
                    delete_list.append(result_info)           #该流式任务完成,上清除任务列表
                    send_more_mark=False
                except:
                    error_msg=traceback.format_exc()
                    logging.error(error_msg)
                    ret_status=-3
                    delete_list.append(result_info)           
                    send_more_mark=False
                    msg_dict['ErrorMsg']=error_msg

                msg_dict['SendMore']=send_more_mark    
                if stype is not None:
                    ret_msg_dict=serializer.dumps(msg_dict,stype)  #这里变成了字符串,不会改的
                else:
                    ret_msg_dict=copy.copy(msg_dict)                       #浅拷贝即可,上面是整key覆盖
                queue2.put_nowait([msgid,ret_status,ret_msg_dict])
            if delete_list:
                for del_item in delete_list:
                    task_flow_list.remove(del_item) #清除
        except:
            logging.error()
        

def modulefile2server(process_id,module_zip_file_name,module_name,queue1,queue2,cmd_arr,service_name,module_data=None,**kwargs):
    if module_zip_file_name:
        sys.path.insert(0,module_zip_file_name)
    import zmq 
    socket_api.ctx=zmq.Context() #要重置,因为context 多进程失效
    core_module=import_module_by_name(module_name,module_data)
    # if isinstance(core_module,str):
    #     queue2.put_nowait([-1,-3,{'ErrorMsg':core_module}]) 
    module2server(process_id,core_module,queue1,queue2,cmd_arr,service_name,**kwargs)


