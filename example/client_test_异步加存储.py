from pycloud import CloudDBClient,get_local_ip,traceback
import test_api


n2=0
n4=0
n1=0
ip=get_local_ip()
a=CloudDBClient(test_api,f'tcp://{ip}:2233')
try:
    a.register(['test_api.py'],18,module_data=[{'x':124,'y':124},{'x':240,'y':240}])
    a.flushfile()
    a.truncate_table('FactorValue') 
    a.wait4done()
except:
    traceback.print_exc()

a.close()