import json
import random
import sys
import re
import time
import openai
import requests
import traceback
import tqdm
import re, os
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import Counter, defaultdict
import requests
import re
from datetime import datetime
import json
from typing import Dict, List, Any, Union
import traceback
import time
import random
import concurrent.futures
import threading
import pandas as pd
from threading import Lock
import glob
write_lock = Lock()


def safe_print(*args, **kwargs):
    with write_lock:
        print(*args, **kwargs, flush=True)

ak = ''
sk = ''


def wrap_with_random_delay(executor, total_tasks, 
                          max_initial_delay=3.0, 
                          min_final_delay=0.01):
    original_submit = executor.submit
    counter = 0
    lock = threading.Lock()
    
    def wrapped_submit(fn, *args, **kwargs):
        nonlocal counter
        
        with lock:
            counter += 1
            current = counter
            if current <= total_tasks:
                delay = current // 50 + random.uniform(0, 2)
            else:
                delay = 0
            
            if current % 1000 == 0 and current <= total_tasks:
                print(f"已提交 {current}/{total_tasks}，延迟: {delay:.3f}s")
        def delayed_fn():
            if delay > 0:
                time.sleep(delay)
            return fn(*args, **kwargs)
        
        return original_submit(delayed_fn)
    
    executor.submit = wrapped_submit
    return executor


def get_access_token():
    # replace with your url
    url = " "
    headers = {
        'Content-Type': '',
        'Accept': ''
    }
    response = requests.request("POST", url, headers=headers, data=payload)
    return response.json().get("access_token")

token = get_access_token()

def req_qianfan2(content, operate_type, t=0.1, top_p=0.7,penalty_score=1):
    llm = LLM(operate_type)
    result = llm.generate(content)
    
    return result
        
class LLM:
    def __init__(self,operate_type,model_name=None):
        # replace with your url
        self.url = ''
        appid = ''
        Authorization = f'Bearer {token}'
        self.headers = {
            'Content-Type': 'application/json',
            'Authorization': Authorization,
            'appid': appid,
            'Host': ''
        }
        self.retry_time = 1
        self.model_name = model_name if model_name else "deepseek-r1"

    def generate(self, prompt):
        data = {
            "model": self.model_name,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0.1,
            "top_p": 0.7,
            "max_tokens": 16000,
            "stream": False,
            "functions": None,
            "function_call": "none"
            }

        retry = 0
        error_num = 0
        json_error=0
        while retry < self.retry_time:
            sleep_time = 2 ** (retry+1) + 5 + random.uniform(1, 10)
            try:
                response = requests.post(self.url, headers=self.headers, json=data)
                if response.status_code == 200:
                    try:
                        results=response.json()['choices'][0]['message']['content'].strip().split('```json')[-1].split('```')[0].strip().replace('\n','')
                        results=json.loads(results)
                        if "query type" not in results or "answer" not in results:
                            continue
                        return json.dumps(results,ensure_ascii=False)
                    except:
                        print('JSON error')
                        return
                elif response.status_code == 403 or response.status_code == 429:
                    if 'ModelArts.81011' in response.text:
                        return
                    error_num += 1
                    time.sleep(random.uniform(min(error_num,20), 40))
                    #print('status_code Error')
                    continue
                else:
                    if 'input token limit' in response.text or 'input characters limit' in response.text and '"error":{"code":"' in response.text:
                        time.sleep(sleep_time)
                        print('Continue Error')
                        retry += 1
                        continue

                    if 'Rate limit reached' in response.text and '"error":{"code":"' in response.text:
                        time.sleep(sleep_time)
                        print('Continue Error')
                        retry += 1
                        continue

                    print(retry, "sleep ",sleep_time)
                    retry += 1 
                    continue
            except Exception as e:
                traceback.print_exc()
                time.sleep(sleep_time)
                retry += 1
                continue
        return 

prompt_new=json.load(open('../prompts/cot-generation.json'))['prompt']

def batch_file(filename, batch_size):
    batch = []
    with open(filename) as f:
        DATA = json.load(f)
        for d in DATA:
            data = {}
            try:
                content = d['messages'][0]['content']
                query = content.split('"query":')[1].split(',"title":')[0].strip('"')
                title = content.split('"title":')[1].split(',"doc":')[0].strip('"')
                doc = content.split('"doc":')[1].split('}')[0].strip('"')
                data['prompt']=prompt_new.replace('<query>',query).replace('<title>',title).replace('<doc>',doc)
                batch.append(data)
            except:
                continue
            if len(batch) % 10000 == 0:
                safe_print(f"Processed {len(batch)} records.", end='\r')
            if len(batch) == batch_size:
                yield batch
                batch = []
        if batch:
            yield batch

def press_qianfan_for_abs_highlight_once(operate_type):
    times=[]
    data_dir = ' '
    filenames = sorted([
        os.path.join(data_dir, filename) 
        for filename in os.listdir(data_dir) 
    ])
    
    save_dir = ' '
    os.makedirs(save_dir, exist_ok=True)
    for filename in filenames:
        save_file = os.path.join(save_dir, os.path.basename(filename))
        max_workers_num = 3000
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers_num)
        
        appid = ''
        executor = wrap_with_random_delay(
            executor, 
            total_tasks=max_workers_num,
            max_initial_delay=4.0,
            min_final_delay=0.05
        )
        batch_num = 0
        with ThreadPoolExecutor(max_workers=max_workers_num) as executor, open(filename) as file:#线程数设为1500
            for batch in batch_file(filename, 200000):
                print(batch_num)
                base = os.path.splitext(os.path.basename(filename))[0]  # 得到 "a"
                save_file = os.path.join(save_dir, f"{base}_{batch_num}.jsonl")
                print(save_file)
                with open(save_file, 'w+') as out3:
                    futures = {executor.submit(req_qianfan2, row['prompt'],
                                            appid, 0.1, 0.7, 1): row for row in batch if 'result' not in row}
                    for future in tqdm.tqdm(as_completed(futures), total=len(futures), miniters=100):
                        try:
                            result = future.result()
                            if result is None:
                                continue
                            d = futures[future]
                            d['result']=result
                        except Exception as e:
                            print('存储失败: {}'.format(future.result()))
                            safe_print(f"Error: {e}")
                        print(json.dumps(d, ensure_ascii=False), file=out3)
                batch_num+=1
                if batch_num==15:
                    return

if __name__ == '__main__':
    press_qianfan_for_abs_highlight_once("add")