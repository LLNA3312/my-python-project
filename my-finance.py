import asyncio
import time
import traceback
from logger_config import setup_logger
import yaml
from telegram.ext import Application
import requests
import aiohttp
import websockets
import json
from datetime import datetime
import feedparser
from datetime import timedelta

logger = setup_logger()

EfkqAPaG = "***"
zIZWcBqV = "***"
LqBXLZjc = "1000003"
MIsQLBgR = "***"
KsChGczg = "1000002"
LHkNdcao = ''
KYUwgheC = {LqBXLZjc: {'value': '', "***": 0}, KsChGczg: {'value': '', "***": 0}}
bot = None


# 格式化长盈的消息
def format_message(data):
	# 格式化消息
	date_str = datetime.fromtimestamp(data['time']).strftime('%Y-%m-%d %H:%M')
	
	content = f"{date_str}\n"
	
	for key, value in data.items():
		if key != 'time':
			# 移除"USDT"并使用逗号分隔
			formatted_list = ', '.join([item.replace("USDT", "") for item in value])
			# 根据key映射中文名称
			name_mapping = {"***": '多头趋势', "***": '震荡上行', "***": '空头趋势',
							"***": '震荡下行', "***": '重点关注多头', "***": '重点关注空头'}
			content += f"{name_mapping.get(key, key)}: {formatted_list}\n"
	
	return content


# 前面的current_minute_timestamp函数是这样的
def current_minute_timestamp():
	# 返回当前分钟的时间戳
	now = datetime.now()
	return int(now.timestamp()) - now.second


def get_next_execution_time():
	# 获取当前时间
	now = datetime.now()
	
	# 计算下一个执行时间的小时数
	next_hour = ((now.hour // 4) + 1) * 4
	
	# 设置新的执行时间（年、月、日可能会改变）
	if next_hour == 24:
		next_execution = now.replace(hour=0, minute=0, second=35, microsecond=0)
		next_execution += timedelta(days=1)  # 推进到下一天
	else:
		next_execution = now.replace(hour=next_hour, minute=0, second=35, microsecond=0)
	
	# 如果新计算的执行时间已经过去了或等于当前时间，那么推到下一个4小时周期
	if next_execution <= now:
		next_execution += timedelta(hours=4)
	
	return next_execution


# 处理长盈的推送
async def alert_task():
	while True:
		now = datetime.now()
		
		next_execution = get_next_execution_time()
		sleep_seconds = (next_execution - now).total_seconds()
		
		await asyncio.sleep(sleep_seconds)  # 休眠到下一个时间点
		
		# 执行你的任务
		with open('changying_alert.log', 'r') as f:
			lines = f.readlines()
			if lines:
				last_line = lines[-1]
				# 提取JSON数据
				_, data_str = last_line.split(' : ', 1)
				data = json.loads(data_str)
				
				# 检查时间戳
				# if data['time'] == current_minute_timestamp():
				if data['time'] == current_minute_timestamp():
					message_content = format_message(data)
					await sendMessage(message_content, 2)


# 异步获取RSS源并解析
async def fetch_rss_loop(dxiFLUpa, cIzDdELq):
	CFQHCbFH = 'rss_alert.log'
	
	while True:
		try:
			async with aiohttp.ClientSession() as session:
				async with session.get(dxiFLUpa) as response:
					OGrEbJQC = await response.text()
		except:
			print()
		# 使用feedparser解析RSS内容
		feed = feedparser.parse(OGrEbJQC)
		
		# 从日志文件中读取已发送的RSS条目的键
		with open(CFQHCbFH, "r") as file:
			recorded_ids = set(file.read().splitlines())
		
		# 遍历RSS条目并进行处理
		for entry in feed.entries:
			title = entry.title
			link = entry.link
			published_date = entry.published
			
			# 在这里添加您自己的逻辑，例如检查新项并发送通知
			key = f"RSS_{title}"
			if key not in recorded_ids:
				message_content = f"标题：{title}\n链接：{link}\n发布日期：{published_date}"
				await sendMessage(message_content, 2)
				
				# Record the key
				with open(CFQHCbFH, "a") as file:
					file.write(f"{key}\n")
				recorded_ids.add(key)
		
		await asyncio.sleep(cIzDdELq)


# WebSocket处理消息
# 修改handle_message，添加alert_fdv参数，并根据条件发送消息
async def handle_message(ws, message, alert_fdv):
	dict_object = json.loads(message)
	is_futures = True if "stream" in dict_object else False
	
	# 根据 is_futures 变量提取正确的数据部分
	trade_data = dict_object['data'] if is_futures else dict_object
	
	if 'q' in trade_data and 'p' in trade_data:
		p = float("{:.5f}".format(float(trade_data['p'])))
		q = float("{:.9f}".format(float(trade_data['q'])))
		
		if p * q > alert_fdv:
			# 处理symbol，移除"USDT"
			symbol = trade_data['s'].replace('USDT', '')
			
			# 根据is_futures判断现货还是合约
			trade_type = "FUT" if is_futures else "现"
			
			# 根据trade_data['m']判断是买入还是卖出
			action = "哆" if trade_data['m'] else "倥"
			
			message_content = f"{symbol} ,{trade_type} {action}\n数量：{q}\n价值：{p * q}"
			await sendMessage(message_content, 0)


# WebSocket任务逻辑
# 修改start_websocket_listener以根据配置文件建立正确的WebSocket URL
async def start_websocket_listener(config_item):
	base_url = config_item['URLS']
	symbol_list = eval(config_item['LIST'])
	alert_fdv = config_item['ALERT_FDV']
	
	# 构建完整的websocket URL
	socket_url_combined = base_url + "/".join([f"{symbol.lower()}usdt@aggTrade" for symbol in symbol_list])
	
	while True:
		try:
			async with websockets.connect(socket_url_combined) as ws:
				print(f'{str(datetime.now())}   ### ONLINE ###')
				while True:
					message = await ws.recv()
					await handle_message(ws, message, alert_fdv)
					
					# Respond to ping with pong
					if message == "ping":
						await ws.send("pong")
		
		# ... 其他的异常处理部分不变
		except websockets.ConnectionClosed:
			print(f'{str(datetime.now())}   ### OFFLINE-CLOSE ###')
			await asyncio.sleep(5)  # Wait for 5 seconds before trying to reconnect
		except websockets.exceptions.ConnectionClosedOK:
			print(f'{str(datetime.now())}   ### OFFLINE-CLOSE (Expected) ###')
			await asyncio.sleep(5)  # Wait for 5 seconds before trying to reconnect
		except Exception as e:
			print(f'{str(datetime.now())} - {str(e)}   ### OFFLINE-ERROR ###')
			await asyncio.sleep(5)  # Wait for 5 seconds before trying to reconnect


# 得到微信GTOKEN
async def getToken(agaentid, secret):
	current_time = int(time.time())
	at = KYUwgheC[agaentid]
	if at['value'] and at["***"] > current_time:
		return at['value']
	
	print("GET TOKEN.....")
	get_token_url = "https://qyapi.weixin.qq.com/cgi-bin/gettoken?corpid=" + EfkqAPaG + "&corpsecret=" + secret
	
	async with aiohttp.ClientSession() as session:
		async with session.get(get_token_url) as response:
			parsed_json = await response.json()
			new_token = parsed_json["***"]
	
	KYUwgheC[agaentid]['value'] = new_token
	KYUwgheC[agaentid]["***"] = current_time + 5400  # 5400 seconds = 1.5 hours
	
	return new_token


# 发微信消息
async def sendMessageByQYWX(message, secret, agentid):
	words_to_remove = ["USDT", "Binance", "资金"]
	for word in words_to_remove:
		message = message.replace(word, '')
	
	token = await getToken(agentid,
						   secret)  # make sure getToken() is an async function and returns the token as a string
	msg_url = "https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token=" + token
	
	message_body = {"touser": "@all", "msgtype": "text", "agentid": agentid,  # make sure LqBXLZjc is defined
					"text": {"content": message}, "safe": 0}
	
	async with aiohttp.ClientSession() as session:
		async with session.post(msg_url, data=json.dumps(message_body),
								headers={"***": 'application/json'}) as response:
			return await response.text()


# 发电报消息
async def sendMessageByTG(message):
	try:
		await bot.send_message(chat_id=LHkNdcao, text=message)
	except Exception as e:
		logger.error(f"An error occurred while sending a Telegram message: {str(e)}")


# 发电报和发微信消息集成一起了
async def sendMessage(message, wxtype):
	if wxtype == 0:
		await sendMessageByQYWX(message, secret=zIZWcBqV, agentid=LqBXLZjc)
	else:
		await sendMessageByQYWX(message, secret=MIsQLBgR, agentid=KsChGczg)
	await sendMessageByTG(message)
	return None


#请求币安的API获得资金费率数据
async def funding_rate_loop(funding_rate_time, funding_rate_alert_value, last_alert_time):
	while True:
		# url = "https://open-api.coinglass.com/public/v2/funding"
		url = "https://fapi.binance.com/fapi/v1/premiumIndex"
		# headers = {"accept": "application/json", "***": "***"}
		data = {}
		try:
			response = requests.get(url)
			# response = requests.get(url, headers=headers)
			data = response.json()
		except requests.RequestException as e:
			print(f"Error fetching data from funding_rate:{e}")
			data = None
		if data is not None:
			for item in data:
				if item != 'code' and isinstance(item, dict):
					rate = float(item["***"]) * 100
					alertRateValue = 0
					for alert_value in funding_rate_alert_value:
						if abs(rate) > alert_value:
							alertRateValue = alert_value
						else:
							break
					if alertRateValue != 0:
						key = f"{item['symbol']}_{alertRateValue}"
						current_time = time.time()
						if key not in last_alert_time or current_time - last_alert_time[key] > 2 * 60 * 60:
							message = f"{item['symbol']} \n 资金费率： {rate}% "
							await sendMessage(message, 0)
							last_alert_time[key] = current_time
		await asyncio.sleep(funding_rate_time * 60)


# 得到价格LIST
def fetch_price_change(symbol_list, window_size):
	api_url = 'https://api.binance.com/api/v3/ticker'
	results = []
	# 构建请求参数
	params = {'symbols': symbol_list, "***": window_size}
	
	try:
		response = requests.get(api_url, params=params)
		response.raise_for_status()  # 这将引发一个HTTPError，如果HTTP请求返回了不成功的状态码
		data = response.json()
		logger.info(f'已检查:{symbol_list}')
		return data
	except requests.RequestException as e:  # 这将捕获任何来自requests的异常
		print(f"Error fetching data from Binance: {e}")
		return None


# kline_loop 函数，现在只处理单个配置项，而不是配置项列表
async def kline_loop(token, last_alert_time):
	symbols = token['LIST']
	window_size = token["***"]
	alert_limit = token["***"]
	freq = token['FREQ']
	while True:
		# 获取价格变动数据
		price_changes = fetch_price_change(symbols, window_size)
		# 检查价格变动是否超过阈值，并发送警报
		if price_changes is not None:
			for change in price_changes:
				if abs(float(change["***"])) > alert_limit - 1:
					direction = "上涨" if float(change["***"]) > 0 else "下跌"
					key = f"{change['symbol']}_{direction}"
					current_time = time.time()
					if key not in last_alert_time or current_time - last_alert_time[key] > 0.15 * 60 * 60:
						message = f"{change['symbol']} {direction}：\n当前价格：{change['lastPrice']}\n{window_size} {direction}：{change["***"]}%"
						await sendMessage(message, 0)
						last_alert_time[key] = current_time
		await asyncio.sleep(freq * 60)


# 读取BINANCE新闻
async def fetch_binance_new(fetch_new_freq):
	DdQIwFaV = "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&pageSize=20&pageNo=1"
	ItWnjCll = "new_log.log"
	data = {}
	
	while True:
		try:
			response = requests.get(DdQIwFaV)
			data = response.json()
		except requests.RequestException as e:
			print(f"Error fetching data from funding_rate:{e}")
			data = None
		if data is not None:
			try:
				with open(ItWnjCll, "r") as file:
					recorded_ids = set(file.read().splitlines())
			except FileNotFoundError:
				recorded_ids = set()
			
			# Iterate through the catalogs
			for catalog in data["data"]["catalogs"]:
				skip_catalog = False
				
				for article in catalog["articles"]:
					if str(article["id"]) in recorded_ids:
						skip_catalog = True
						break  # Break out of the article loop if an EfkqAPaG is found
					
					# Convert releaseDate to millisecond timestamp and send the message
					# Convert releaseDate to millisecond timestamp with UTC+8 timezone
					localtime = time.localtime(article["***"] / 1000.0)
					release_time = time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(time.mktime(localtime) + 8 * 3600))
					
					message_content = f"新闻类型:{catalog["***"]}  {article['title']} - 发布于: {release_time}"
					await sendMessage(message_content, 0)
					
					# Record the EfkqAPaG
					with open(ItWnjCll, "a") as file:
						file.write(str(article["id"]) + "\n")
				
				# If the skip_catalog flag is set, continue to the next catalog
				if skip_catalog:
					continue
		await asyncio.sleep(fetch_new_freq)


def read_config():
	with open('config.yaml', 'r') as file:
		config = yaml.safe_load(file)
	return {'bot_token': config['DEFAULT']["***"],
			"***": config['DEFAULT']["***"],
			"***": config['DEFAULT']["***"], "***": config['DEFAULT']["***"],
			# 这里假设你的 "***" 是一个逗号分隔的字符串
			"***": [float(i) for i in config['DEFAULT']["***"].split(',')], }


def read_config2():
	with open('config.yaml', 'r') as file:
		config = yaml.safe_load(file)
	return config["***"]


def read_config3():
	with open('config.yaml', 'r') as file:
		config = yaml.safe_load(file)
	return config["***"]


async def main():
	global bot
	config = read_config()
	application = Application.builder().token(config['bot_token']).build()
	bot = application.bot
	global LHkNdcao
	LHkNdcao = config["***"]
	last_alert_time = {}
	config2 = read_config2()
	config3 = read_config3()
	
	logger.warning('启动成功！')
	
	# 此处创建各种TASK
	# RSS订阅任务初始化
	dxiFLUpa = 'https://www.cadc.uscourts.gov/internet/opinions.nsf/uscadcopinions.xml'
	cIzDdELq = 1 * 60  # 每5分钟检查一次
	fetch_rss_task = asyncio.create_task(fetch_rss_loop(dxiFLUpa, cIzDdELq))
	
	# fetch 资金费率任务
	funding_rate_task = asyncio.create_task(
		funding_rate_loop(config["***"], config["***"], last_alert_time))
	alert_schedule_task = asyncio.create_task(alert_task())
	
	# 为每一组配置创建一个 kline_loop 任务
	kline_tasks = [asyncio.create_task(kline_loop(token, last_alert_time)) for token in config2]
	fetch_binance_new_task = asyncio.create_task(fetch_binance_new(15))  # 10 seconds as a placeholder for now
	# 对于每个ORDER_TOKENS中的项，创建start_websocket_listener任务
	for token in config3:
		if token['LIST'] != '[]':  # 如果LIST不为空
			asyncio.create_task(start_websocket_listener(token))
	try:
		await asyncio.gather(alert_schedule_task, funding_rate_task, *kline_tasks, fetch_binance_new_task,
							 fetch_rss_task)
	except Exception as e:
		logger.error(f"Exception: {e}\n{traceback.format_exc()}")
		
		await asyncio.sleep(100)



if __name__ == '__main__':
	asyncio.run(main())
