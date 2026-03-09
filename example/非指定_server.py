
from pycloud import NodeWorkerManager,get_local_ip,get_order_port
if __name__=='__main__':
    ip=get_local_ip()
    port=get_order_port(ip)
    a=NodeWorkerManager(port,'tcp://127.0.0.1:2234')
    a.run()