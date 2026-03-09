
from pycloud import NodeDBManager,get_local_ip,get_order_port
if __name__=='__main__':
    ip=get_local_ip()
    port=get_order_port(ip)
    a=NodeDBManager(port,'tcp://127.0.0.1:2234')
    a.run()