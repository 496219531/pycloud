from pycloud import CloudClientUDF,get_local_ip,traceback
import test_api


n2=0
n4=0
n1=0
ip=get_local_ip()
a=CloudClientUDF(test_api,f'tcp://{ip}:2233')
try:
    a.register(['test_api.py'],18,module_data=[{'x':124,'y':124},{'x':240,'y':240}])
    for i in range(200):
        print('aaa')
        a.a(123,234)
        a.b(123,234)
    for mid ,ret_msg in a.get_results(10):
        print(mid,ret_msg)
        if ret_msg[0]==2:
            n2+=1
        elif ret_msg[0]==4:
            n4+=1
        else:
            n1+=1
    for mid,ret_msg in a.get_results():
        print(mid,ret_msg)
        if ret_msg[0]==2:
            n2+=1
        else:
            n4+=1
except:
    traceback.print_exc()
print(n2,n4)
a.close()