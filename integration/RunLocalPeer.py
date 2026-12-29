#!/usr/bin/env python3
"""Independent local synthetic Flink REST/SQL Gateway peer; no credentials or real cluster."""
import json,os,pathlib,shutil,socket,subprocess,tempfile,threading,time
ROOT=pathlib.Path(__file__).resolve().parent.parent
S="12345678-1234-1234-1234-123456789abc";O="abcdef01-1234-1234-1234-123456789abc";J="0123456789abcdef0123456789abcdef"
SP=f"/v2/sessions/{S}";OP=SP+f"/operations/{O}";Q=OP+"/result/"
CASES=("happy","redirect","duplicate","truncated","timeout","overcap","wrong_page","skip_token","wrong_job","bad_close")
def take(conn,n):
    raw=bytearray()
    while len(raw)<n:
        chunk=conn.recv(n-len(raw))
        if not chunk:raise AssertionError("short request")
        raw.extend(chunk)
    return bytes(raw)
def request(conn,listener):
    conn.settimeout(3);head=bytearray()
    while not head.endswith(b"\r\n\r\n"):
        assert len(head)<8192;head.extend(take(conn,1))
    line,*raw=head[:-4].decode("ascii").split("\r\n");method,target,version=line.split(" ");assert version=="HTTP/1.1"
    fields={}
    for entry in raw:
        k,v=entry.split(":",1);k=k.lower();assert k not in fields;fields[k]=v.strip()
    assert fields['host']==f"127.0.0.1:{listener.getsockname()[1]}" and fields['accept']=='application/json' and 'authorization' not in fields
    size=int(fields.get('content-length','0'));assert size<=8192
    if size:assert fields['content-type']=='application/json'
    return method,target,take(conn,size)
def send(conn,obj):
    body=obj if isinstance(obj,bytes) else json.dumps(obj,separators=(",",":"),ensure_ascii=False).encode();conn.sendall(f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n".encode()+body)
def page(token,kind,second):
    columns=[{'name':'id','logicalType':{'type':'BIGINT','nullable':False}}, {'name':'price','logicalType':{'type':'DECIMAL','nullable':False,'precision':10,'scale':4}}, {'name':'score','logicalType':{'type':'DOUBLE','nullable':True}}, {'name':'name','logicalType':{'type':'VARCHAR','nullable':True,'length':3}}]
    if second:columns=[{'logicalType':dict(reversed(list(c['logicalType'].items()))),'name':c['name']} for c in columns]
    # Send exact numeric JSON lexemes without Python float conversion.
    fields='[9007199254740993,-123.4500,9223372036854775808,null]' if second else '[9007199254740993,-123.4500,9223372036854775808,"茶"]'
    body='{"resultType":"PAYLOAD","nextResultUri":'+json.dumps(Q+str(token)+'?rowFormat=JSON')+',"results":{"columns":'+json.dumps(columns,separators=(',',':'))+',"data":[{"kind":'+json.dumps(kind)+',"fields":'+fields+'}]}}'
    return body.encode()
def peer(listener,mode,errors):
    try:
        if mode=='happy':
            steps=[('GET','/jobs/overview',None,{'jobs':[{'jid':J,'name':'茶','state':'RUNNING'}]}),('GET','/jobs/'+J,None,{'jid':J}),('GET','/jobs/'+J+'/checkpoints',None,{'counts':{'completed':0}}),('POST','/v2/sessions',{}, {'sessionHandle':S}),('POST',SP+'/statements',{'statement':"SELECT '茶' AS quoted"},{'operationHandle':O}),('GET',OP+'/status',None,{'status':'RUNNING'}),('GET',Q+'0?rowFormat=JSON',None,{'resultType':'NOT_READY','nextResultUri':Q+'0?rowFormat=JSON'}),('GET',Q+'0?rowFormat=JSON',None,page(1,'INSERT',False)),('GET',Q+'1?rowFormat=JSON',None,page(2,'UPDATE_AFTER',True)),('GET',Q+'2?rowFormat=JSON',None,{'resultType':'EOS','nextResultUri':None}),('DELETE',OP+'/close',None,{'status':'CLOSED'}),('DELETE',SP,None,{'status':'CLOSED'})]
            for method,target,body,reply in steps:
                conn,_=listener.accept()
                with conn:
                    m,t,b=request(conn,listener);assert (m,t)==(method,target),(m,t,method,target)
                    assert (json.loads(b) if b else None)==body
                    send(conn,reply)
        else:
            conn,_=listener.accept()
            with conn:
                m,t,b=request(conn,listener)
                if mode in ('wrong_page','skip_token'):
                    assert (m,t,b)==('GET',Q+'0?rowFormat=JSON',b'');send(conn,{'resultType':'PAYLOAD','nextResultUri':('http://127.0.0.1:9'+Q+'1') if mode=='wrong_page' else Q+'2','results':{}})
                elif mode=='wrong_job':assert (m,t,b)==('GET','/jobs/'+J,b'');send(conn,{'jid':'f'*32})
                elif mode=='bad_close':assert (m,t,b)==('DELETE',SP,b'');send(conn,{'status':'RUNNING'})
                else:
                    assert (m,t,json.loads(b))==('POST','/v2/sessions',{})
                    if mode=='redirect':conn.sendall(b'HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:9/other\r\nContent-Length: 0\r\n\r\n')
                    elif mode=='timeout':time.sleep(.2)
                    elif mode=='overcap':send(conn,{'sessionHandle':S,'extra':'x'*1024})
                    elif mode=='truncated':conn.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}')
                    else:
                        body=b'{"sessionHandle":"'+S.encode()+b'","s\\u0065ssionHandle":"'+S.encode()+b'"}'
                        conn.sendall(f'HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n'.encode()+body)
        listener.settimeout(.08)
        try:extra,_=listener.accept();extra.close();raise AssertionError('unexpected replay/poll')
        except TimeoutError:pass
    except BaseException as exc:errors.append(exc)
def main():
    compiler=os.environ.get('WANG_GATE_COMPILER','wang')
    with tempfile.TemporaryDirectory(prefix='wang-flink-peer-') as directory:
        w=pathlib.Path(directory);app=w/'app';app.mkdir();out=w/'native';out.mkdir();shutil.copytree(ROOT/'src',app/'src');(app/'integration').mkdir();shutil.copy2(ROOT/'integration/LocalPeer.wang',app/'integration/LocalPeer.wang')
        (app/'wang.toml').write_text((ROOT/'wang.toml').read_text().replace('entry = "src/Lib.wang"','entry = "integration/LocalPeer.wang"'));shutil.copy2(ROOT/'wang.lock',app/'wang.lock')
        subprocess.run([compiler,'check',str(app),'--ownership'],check=True,timeout=60);subprocess.run([compiler,'build-bin',str(app),'--no-plugins','-o',str(out)],check=True,timeout=60)
        native=out/('wang-flink.exe' if os.name=='nt' else 'wang-flink');assert native.is_file()
        for lane in ('vm','native'):
            for mode in CASES:
                errors=[]
                with socket.socket() as listener:
                    listener.bind(('127.0.0.1',0));listener.listen(2);listener.settimeout(4);endpoint=f'127.0.0.1:{listener.getsockname()[1]}'
                    thread=threading.Thread(target=peer,args=(listener,mode,errors));thread.start();cmd=[compiler,'run',str(app),'--',mode,endpoint] if lane=='vm' else [str(native),mode,endpoint]
                    result=subprocess.run(cmd,cwd=ROOT,capture_output=True,timeout=12);thread.join(5)
                    assert not thread.is_alive() and not errors,(lane,mode,errors)
                    assert result.returncode==0,(lane,mode,result.returncode,result.stderr.decode(errors='replace'))
                    print(lane,mode,'PASS')
if __name__=='__main__':main()
