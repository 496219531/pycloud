from pycloud import CloudClient

client=CloudClient(None,'tcp://10.168.30.154:5125')

def get_file_data(fname):
    with open(fname,'rb') as f:
        data=f.read()
    return data


msg={
      'Files':{k:get_file_data(k) for k in ['pycloud-2.5.0-py3-none-any.whl','worker_server_udf.py']},
      'Cmds':['pip install pycloud-2.5.0-py3-none-any.whl --force ',
              ]
    }

all_worker=client.get_worker_info(None)

for all_worker

