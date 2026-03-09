# coding:utf-8

import logging, os, time, traceback
import json
import requests


class flarelog:
    def __init__(self, logger ='flare'):
        self.fileHandlerName = ''
        self.fileHandler = None
        self.loggerName = logger
        self.logger = logging.getLogger(logger)
        self.logger.setLevel(logging.INFO)
        # self.logger.setLevel(logging.WARNING)
        # self.logger.setLevel(logging.ERROR)
        #self.logger.setLevel(logging.DEBUG)
        self.formatter = logging.Formatter('''{"time":"%(asctime)s","level": "%(levelname)s","MSG":%(message)s}''')
        self.GUID = ''
        # 控制台
        ch = logging.StreamHandler()
        ch.setLevel(logging.INFO)
        ch.setFormatter(self.formatter)
        self.logger.addHandler(ch)
        print('LOG init')

    def set_guid(self,guid):
        self.GUID = guid

    def setfh(self):
        fname = time.strftime("%Y%m%d%H")
        if fname != self.fileHandlerName:
            # 移除原来的句柄
            if self.fileHandler != None:
                self.logger.removeHandler(self.fileHandler)
                # 设置日志文件保存位置
            path =  'log/' + self.loggerName + '/'

            if os.path.isdir(path) == False:
                os.makedirs(path)
            fh = logging.FileHandler(path + fname + '.log')
            fh.setLevel(logging.DEBUG)
            fh.setFormatter(self.formatter)
            self.logger.addHandler(fh)

            self.fileHandlerName = fname
            self.fileHandler = fh
            # 格式化日志内容

    def _fmtInfo(self, is_error=False, *args, **kwargs):
        # schedule_id = kwargs.get('schedule_id', '')
        # schedule_name = kwargs.get('schedule_name', '')
        # fund_type = kwargs.get('fund_type', '')
        # cal_type = kwargs.get('cal_type', 'null')
        # module_name = kwargs.get('module_name', '')
        # start_time = kwargs.get('start_time', '')
        # end_time = kwargs.get('end_time', '')
        # total_time = kwargs.get('total_time', 'null')
        logdict={}
        logkey_list=['scheduleID','taskType','taskId','taskAddress','dbaddress',"Version",'moduleName','startTime','endTime']
        param_list= ['schedule_id','task_type','task_id','task_address','db_address','version_info','module_name','start_time','end_time']
        # for logkey,param in zip(logkey_list,param_list):
        #     logdict[logkey]= kwargs.get(param, '')  # task_info['TaskID']

        if len(args) > 0:
            message = args[0]
        else:
            message = kwargs.get('message', '')
        if is_error:
            message += '\n' + traceback.format_exc()
        for k,v in kwargs.items():
            logdict[k]=v
        logdict['message']=message

        if 'startTime' in logdict and 'endTime' in logdict:
            if logdict['startTime'] !='' and logdict['endTime'] !='' :
                logdict['totolTime'] = logdict['endTime'] - logdict['startTime']

        return json.dumps(logdict)

    def debug(self, *args, **kwargs):
        """
        schedule_id: 调度ID（XXLJob传入的ParentID）
        schedule_name: 调度名称（生产计算，测试计算）
        fund_type: 基金类型（公募，私募）
        cal_type: 计算类型（３，５，８）
        module_name: 模块名称（FundYield。。。）
        start_time: 开始时间
        end_time: 结束时间
        total_time: 耗时
        message: 消息
        """
        _info = self._fmtInfo(False, *args, **kwargs)
        try:
            self.setfh()
            self.logger.debug(_info)
            # self.logger.debug('GUID:{0},{1}'.format(self.GUID,_info))
        except:
            print( 'debug:' + _info)

        # print(_info)
        pass

    def error(self, *args, **kwargs):
        """
        schedule_id: 调度ID（XXLJob传入的ParentID）
        schedule_name: 调度名称（生产计算，测试计算）
        fund_type: 基金类型（公募，私募）
        cal_type: 计算类型（３，５，８）
        module_name: 模块名称（FundYield。。。）
        start_time: 开始时间
        end_time: 结束时间
        total_time: 耗时
        message: 消息
        """
        _info = self._fmtInfo(True, *args, **kwargs)
        try:
            self.setfh()
            self.logger.error(_info)
            # self.logger.error('GUID:{0},{1}'.format(self.GUID,_info))
        except:
            print('error:' + _info)
        # print(_info)
        pass

    def info(self, *args, **kwargs):
        """
        schedule_id: 调度ID（XXLJob传入的ParentID）
        schedule_name: 调度名称（生产计算，测试计算）
        fund_type: 基金类型（公募，私募）
        cal_type: 计算类型（３，５，８）
        module_name: 模块名称（FundYield。。。）
        start_time: 开始时间
        end_time: 结束时间
        total_time: 耗时
        message: 消息
        """
        _info = self._fmtInfo(False, *args, **kwargs)
        try:
            self.setfh()
            self.logger.info(_info)
            # self.logger.info('GUID:{0},{1}'.format(self.GUID,_info))
        except:
            print( 'info:' + _info)

        # print(_info)
        pass

    def warning(self, *args, **kwargs):
        """
        schedule_id: 调度ID（XXLJob传入的ParentID）
        schedule_name: 调度名称（生产计算，测试计算）
        fund_type: 基金类型（公募，私募）
        cal_type: 计算类型（３，５，８）
        module_name: 模块名称（FundYield。。。）
        start_time: 开始时间
        end_time: 结束时间
        total_time: 耗时
        message: 消息
        """
        _info = self._fmtInfo(False, *args, **kwargs)
        try:
            self.setfh()
            self.logger.warning(_info)
            # self.logger.warning('GUID:{0},{1}'.format(self.GUID,_info))
        except:
            print( 'warning:' + _info)
        # print(_info)
        pass

    def dingding(self, isAtAll=False, is_error=False, url_group='值班问题小群', *args, **kwargs):
        """
        向钉钉发送日志信息
        :param database:
        :return:
        """
        url_dict = {'值班问题小群':
            'https://oapi.dingtalk.com/robot/send?access_token=1fbf55f8a11e94ed2cffb27a139cf2875b5a951203cc4d00e1dfadad08201b71',
        '反恐作战群':
            'https://oapi.dingtalk.com/robot/send?access_token=66c154807157d9d4b254f450963af6f50ba2cc54ce8ccb2af36a8555d3950c02',
        '投研支持群':
            'https://oapi.dingtalk.com/robot/send?access_token=0479338384d2a4774bc25bc52e92e4e631af85b9b16bcd9aa04f6e83b9730b29',
        '系统监控群':
            'https://oapi.dingtalk.com/robot/send?access_token=5ca49e99d9991e45970680695d4a457fc61219e2ca9a2ff0617eec5289272509',
        '值班群':
            'https://oapi.dingtalk.com/robot/send?access_token=203615a57b32f4b8e40dbb40ba7c89ee22cea706ee1a73c06442f74e4c0e34a2'
        }
        if url_group not in url_dict.keys():
            url_group = '值班问题小群'
        url = url_dict.get(url_group)
        if len(args) > 0:
            message = args[0]
        else:
            message = kwargs.get('message', '')
        if is_error:
            message += '\n' + traceback.format_exc()
        mobiles = kwargs.get('mobiles', [])
        content = "Log：" + "\n" + message
        headers = {'content-type': 'application/json'}
        if len(mobiles) == 0:
            params = {'text': {"content": content}, 'msgtype': 'text', 'at': {'isAtAll': isAtAll}}
        else:
            params = {'text': {"content": content}, 'msgtype': 'text', 'at': {'isAtAll': isAtAll, 'atMobiles':mobiles}}
        requests.post(url=url, headers=headers, data=json.dumps(params))


__log=flarelog()

def LOG():
    return __log