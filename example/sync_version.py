from pycloud import CloudClient

client=CloudClient(None,'tcp://10.168.30.154:5125')

def get_file_data(fname):
    with open(fname,'rb') as f:
        data=f.read()
    return data


msg={
      'Files':{k:get_file_data(k) for k in ['pycloud-2.5.2-py3-none-any.whl']},
      'Cmds':['pip install pycloud-2.5.2-py3-none-any.whl --force '],
      'Reboot':True
    }

client.check_update()
# all_worker=client.get_worker_info(None)
# client.task_queue.new_queue_end(list(all_worker.keys()))

ready_ip_list=[]
for addr in client.worker_addr_list:
    ip=addr.replace('//','').split(':')[1]
    if ip in ready_ip_list:
        continue
    ready_ip_list.append(ip)
    client.task_queue.put(msg,'UpdateSys',addr=addr)

