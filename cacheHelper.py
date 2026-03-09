import time

class cachescore:
    def __init__(self,cite_SN,access_counter=1,access_counter_weight=10):
        self.access_counter_weight=access_counter_weight
        self.access_counter=access_counter  #累计被引用的次数 
        self.cite_SN=cite_SN   #最新被引用的序号
        self.cite_time=time.time()
        self.score=self.access_counter*self.access_counter_weight+self.cite_SN  #  weight :1

    def update_score(self, cite_SN,access_counter=None):
        self.cite_SN=cite_SN
        if access_counter is None:
            self.access_counter+=1
        else:
            self.access_counter=access_counter
        self.cite_time=time.time()
        self.score=self.access_counter*self.access_counter_weight+self.cite_SN  #  weight :1
        return self.score

def get_data_func_wraper(get_single_data_func):
    def a(keylist):
        ret_dict={}
        for k in keylist:
            ret_dict[k]=get_single_data_func(k)
        return ret_dict
    return a

class cachehelper:
    # get_data_func 入参必须是key list ,结果是dict  ，这是给那种一次可以取很多的结果，而且效率明显高的情况。
    def __init__(self,max_len,get_single_data_func=None,out_date_time=40000,delete_data_func=None,item_out_date_time=None,get_data_func=None):
        self.data_max_length = max_len  # 指定缓存条数
        self.cite_SN=0
        self.data_dict = {}
        if get_data_func is None:
            self.get_data_func=get_data_func_wraper(get_single_data_func)
        else:
            self.get_data_func=get_data_func
        self.data_len=0
        self.update_time=time.time()
        self.out_date_time=out_date_time
        self.item_out_date_time=item_out_date_time
        self.delete_data_func=delete_data_func

    # 取出缓存数据

    def get(self,scr_key_list):
        # 从dic中取得缓存数据
        self.check_out_time()
        if type(scr_key_list)!=list:
            key_list=[scr_key_list]
        else:
            key_list=list(set(scr_key_list))

        res_dict={}
        miss_key_list=[]
        self.cite_SN+=1
        for key in key_list:
            info=self.data_dict.get(key)
            if info is not None:
                info[0].update_score(self.cite_SN)
                res_dict[key]=info[1]
            else:
                miss_key_list.append(key)
        if miss_key_list:
            new_data_dict=self.get_data_func(miss_key_list)
            if new_data_dict is None:
                return res_dict
            for key,value in new_data_dict.items():
                self.set(key,value)
            res_dict.update(new_data_dict)
        if type(scr_key_list)!=list:
            return res_dict[scr_key_list]
        else:
            return res_dict

    def clear(self):
        self.reset()

    def reset(self):
        if self.delete_data_func is not None:
            for info in self.data_dict.values():
                self.delete_data_func(info[1])
        self.data_dict={}
        self.cite_SN=0
        self.data_len = 0

    def check_out_time(self):
        now=time.time()
        if self.out_date_time>0 and now > self.update_time+self.out_date_time:
            self.reset()
            self.update_time=time.time()
        elif self.item_out_date_time is not None:
            out_time=now-self.item_out_date_time
            out_key=[k for k,v in self.data_dict.items() if v[0].cite_time<out_time]
            for k in out_key:
                x=self.data_dict.pop(k)
                if self.delete_data_func is not None:
                    self.delete_data_func(x[1])

            self.data_len=len(self.data_dict)            

    # 设置缓存数据
    def set(self,key,value):
        # 如果缓存数据达到最大值，删除Queue及Dic中的数据
        if self.data_len>=self.data_max_length:
            t_key = min(self.data_dict,key=lambda k:self.data_dict[k][0].score)
            x=self.data_dict.pop(t_key)
            if self.delete_data_func is not None:
                self.delete_data_func(x[1])
        else:
            self.data_len+=1
        # 保存Key到最后，保存缓存
        self.data_dict[key] = [cachescore(self.cite_SN,access_counter_weight=(1+self.data_max_length*0.01)),value]


if __name__ == '__main__':
    a = {1:2}
    func = lambda x: x+10
    ca = cachehelper(5,get_single_data_func=func,item_out_date_time=30)
    print(ca.get([1,2,3]))
    print(ca.get([2,3]))
