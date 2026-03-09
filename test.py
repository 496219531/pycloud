from flask import Flask, render_template, jsonify
from threading import Thread
import pandas as pd
import time

app = Flask(__name__)

class NodeManagerServer():
    def __init__(self, portid, master_server_addr, max_task_num=10000, white_worker_ip_list=None, black_worker_ip_list=None, max_process_num=processor_num, out_time=30):
        self.portid = portid
        self.myip = get_local_ip()
        self.out_queue_addr = f'tcp://{self.myip}:{portid}'
        self.master_server_addr = master_server_addr
        self.max_process_num = max_process_num
        self.max_task_num = max_task_num
        self.service_dict = {}
        self.white_worker_ip_list = white_worker_ip_list
        self.black_worker_ip_list = black_worker_ip_list
        self.rep_end = Manager(self.out_queue_addr)
        self.sync_pub_end = StatusPub(self.master_server_addr)
        self.extra_key_dict = {}
        self.out_time = out_time

    def update_system(self, system_info):
        # 更新系统信息，包括文件和命令
        file_dict = system_info['Files']
        for file_name, data in file_dict.items():
            try:
                dir_name = os.path.dirname(file_name)
                if dir_name:
                    os.makedirs(dir_name, exist_ok=True)
                with open(file_name, 'wb') as f:
                    f.write(data)
            except Exception as e:
                logging.error(f'Error updating file [{file_name}]: {e}')
        cmd_list = system_info.get('Cmds')
        if cmd_list:
            for cmd in cmd_list:
                os.system(cmd)

    def run(self):
        # 运行主循环，处理消息和管理服务
        while True:
            self.handle_messages()
            self.manage_services()
            time.sleep(0.05)  # 减少循环间隔时间以提高性能

    def handle_messages(self):
        # 处理接收到的消息
        msg_dict_list = self.rep_end.recvs(1, max_num=10)
        if msg_dict_list is not None:
            for addr, msg_dict in msg_dict_list:
                self.process_message(addr, msg_dict)

    def process_message(self, addr, msg_dict):
        # 处理单个消息
        msgtype = msg_dict.get('MsgType')
        if msgtype == 'UpdateSys':
            self.update_system(msg_dict)
            self.rep_end.reply(0, addr=addr)
        elif msgtype == 'HeartBeat':
            self.rep_end.reply(self.get_service_status(), addr=addr)
        # 其他消息处理逻辑...

    def manage_services(self):
        # 管理服务状态
        for service_name, info_dict in self.service_dict.items():
            self.handle_tasks(service_name, info_dict)
            self.check_service_status(service_name, info_dict)
        self.pub_status()  # 发布服务状态

    def handle_tasks(self, service_name, info_dict):
        # 处理服务任务
        # 实现你的任务处理逻辑...

    def check_service_status(self, service_name, info_dict):
        # 检查服务状态
        # 实现你的服务状态检查逻辑...

    def pub_status(self):
        # 发布服务状态
        status_dict = self.get_service_status()
        msg = {'ServiceInfo': status_dict, 'NetPath': self.out_queue_addr}
        self.sync_pub_end.send(msg)

    def get_service_status(self):
        # 获取服务状态信息
        status_dict = {
            'ServiceName': list(self.service_dict.keys()),
            # 其他状态信息...
        }
        return status_dict

    def register_service(self, service_name, msgip, service_info):
        # 注册服务
        # 实现你的服务注册逻辑...

    def unregister_service(self, msgip, service):
        # 注销服务
        # 实现你的服务注销逻辑...

    def terminate_service(self, service=None):
        # 终止服务进程
        # 实现你的服务终止逻辑...

if __name__ == '__main__':
    # 启动 Flask 应用
    app.run(debug=True)
