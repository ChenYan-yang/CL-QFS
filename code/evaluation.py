import json
import random
import sys
import re
import time
import openai
import requests
import tqdm
import re, os
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import Counter, defaultdict
from threading import Lock
write_lock = Lock()

def safe_print(*args, **kwargs):
    with write_lock:
        print(*args, **kwargs, flush=True)


ak = ''
sk = ''


def get_access_token():
    
    # replace with your url
    url = ""
    payload = json.dumps("")
    headers = {
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    response = requests.request("POST", url, headers=headers, data=payload)
    return response.json().get("access_token")


token = get_access_token()


def req_qianfan2(content, model, t=0.1, top_p=0.7,penalty_score=1):
    # replace with your api url
    api_url = ""
    url = "{}?access_token=".format(api_url) + token
    headers = {
        'Content-Type': '',
        'Authorization': ''
    }
    template = r'''{"model": "deepseek-v3","messages": [{"role": "user","content": "test"}],"temperature": 0.1,"top_p": 0.95,"repeat_penalty": 1.05}'''
    data = json.loads(template)
    data['messages'][0]['content'] = content
    data['model'] = model
    retry = 3
    
    while retry > 0:
        try:
            res = requests.post(api_url, json=data, headers=headers, timeout=60)
            if 'input token limit' in res.text or 'input characters limit' in res.text:
                raise Exception('input token limit')
            if 'Rate limit reached' in res.text:
                raise Exception('Rate limit reached')
            if 'request limit by resouce cluster' in res.text:
                raise Exception('request limit by resouce cluster')
            t = json.loads(res.text)['choices'][0]['message']['content'].strip()
            result = json.loads(t.replace('\n', ''))  # make sure the result is in json format
            if 'faithfulness' not in result or 'relevance' not in result or 'fluency' not in result or 'highlight' not in result:
                raise Exception('faithfulness or relevance or fluency or highlight not in result')
            return result
        except Exception as e:
            try:
                print('req_qianfan error', str(e), res.text)
            except Exception as e2:
                # pass
                print('req_qianfan error (no res):', str(e))
            if 'input token limit' in str(e) or 'input characters limit' in str(e):
                return None
            if 'Max retries exceeded with url' in str(e) or 'Connection aborted' in str(
                e) or 'Rate limit reached' in str(e) or 'request limit by resouce cluster' in str(e):
                print('sleep')
                time.sleep(30)
                continue
            time.sleep(3)
            retry -= 1
    return None




def batch_file(filename, batch_size):
    batch = []
    with open(filename) as f:
        for l in f:
            d = {}
            t = json.loads(l.strip())
            content = t['prompt']
            result = t['result']
            query = content.split('"query":')[1].split(',"title":')[0].strip('"')
            title = content.split('"title":')[1].split(',"doc":')[0].strip('"')
            doc = content.split('"doc":')[1].split('}')[0].strip('"')
            summary = json.loads(result)['answer']
            d['query'] = query
            d['title'] = title
            d['doc'] = doc
            d['summary'] = summary
            batch.append(d)
            if len(batch) % 10000 == 0:
                safe_print(f"Processed {len(batch)} records.", end='\r')
            if len(batch) == batch_size:
                yield batch
                batch = []
    if batch:
        yield batch


def press_qianfan_for_abs_highlight_once(i):
    times=[]

    prompt_template = json.load(open('../prompts/evaluation.json'))['prompt']

    # replace with your model name
    models = ['']
    model = models[int(i)]
    data_dir = ''
    filenames = sorted([
        os.path.join(data_dir, filename) 
        for filename in os.listdir(data_dir) 
    ])
    save_dir = ''
    os.makedirs(save_dir, exist_ok=True)
    for filename in filenames:
        save_file = os.path.join(save_dir, os.path.basename(filename))
        with ThreadPoolExecutor(max_workers=8) as executor:#线程数设为1500
            batch_num = 0
            #for batch in batch_file(filename, 200000):
            for batch in batch_file(filename, 200):
                futures = {executor.submit(req_qianfan2,
                                        prompt_template.replace('<query>', d['query']).replace(
                                            '<title>', d['title']).replace('<doc>', d['doc']).replace('<summary>', d['summary']),
                                        model, 0.1, 0.7, 1): d for d in batch}
                for future in tqdm.tqdm(as_completed(futures), total=len(futures), miniters=100):
                    try:
                        result = future.result()
                        if result is None:
                            continue
                        faithfulness = result['faithfulness']
                        relevance = result['relevance']
                        fluency = result['fluency']
                        highlight = result['highlight']
                        d = futures[future]
                        d['faithfulness'] = faithfulness
                        d['relevance'] = relevance
                        d['fluency'] = fluency
                        d['highlight'] = highlight
                    except Exception as e:
                        safe_print(f"Error: {e}")
                base = os.path.splitext(os.path.basename(filename))[0]  # 得到 "a"
                save_file = os.path.join(save_dir, f"{base}_{batch_num}.jsonl")
                print(save_file)
                with open(save_file, 'w+') as out3:
                    for t in batch:
                        print(json.dumps(t, ensure_ascii=False), file=out3)
                    batch_num+=1
            print('Done!!!')


if __name__ == '__main__':
    press_qianfan_for_abs_highlight_once(0)
    
