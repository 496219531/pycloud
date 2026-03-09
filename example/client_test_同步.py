from pycloud import CloudClient,get_local_ip,traceback
import test_api

ip=get_local_ip()
test_api=CloudClient(test_api,f'tcp://{ip}:2233','test_api',async_mark=False)
try:
    for i in range(200):
        print('aaa')
        x=test_api.a(123,234)
        y=test_api.b(123,234)
        print(x,y)
except:
    traceback.print_exc()
test_api.close()