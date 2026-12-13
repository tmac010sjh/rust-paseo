#!/usr/bin/python3
"""Isolated native Claude peer: stdin/stdout + task gate in the test home only."""
import json, os, time
from pathlib import Path

def emit(message):
    print(json.dumps(message), flush=True)

native = "offline-child-session"
for line in __import__('sys').stdin:
    message = json.loads(line)
    if message.get('type') == 'control_request':
        emit({'type':'control_response','response':{'subtype':'success','request_id':message['request_id'],'response':{}}})
        if message['request']['subtype'] == 'initialize':
            emit({'type':'system','subtype':'init','session_id':native})
    elif message.get('type') == 'user':
        emit({'type':'stream_event','session_id':native,'event':{'type':'message_start','message':{'id':'parent-answer'}}})
        emit({'type':'system','subtype':'task_started','task_id':'task','tool_use_id':'child','task_type':'local_agent','subagent_type':'Explore','description':'offline task','prompt':'read local fixtures'})
        emit({'type':'system','subtype':'task_started','task_id':'shell','tool_use_id':'shell','task_type':'local_bash','subagent_type':'general-purpose'})
        for tokens in [1000, 1000, 1001, 1049]:
            emit({'type':'system','subtype':'task_progress','task_id':'task','usage':{'total_tokens':tokens}})
        gate = Path(os.environ['CHILD_TEST_GATE'])
        deadline = time.monotonic() + 20
        while not gate.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        if not gate.exists():
            raise RuntimeError('isolated child test gate deadline')
        # Re-announcement changes the wire alias, while the public identity stays `child`.
        emit({'type':'system','subtype':'task_started','task_id':'task','tool_use_id':'alias','task_type':'local_agent','subagent_type':'Plan'})
        emit({'type':'stream_event','parent_tool_use_id':'alias','event':{'type':'content_block_delta','index':0,'delta':{'type':'text_delta','text':'child'}}})
        emit({'type':'stream_event','parent_tool_use_id':'alias','event':{'type':'content_block_start','index':1,'content_block':{'type':'tool_use','id':'read','name':'Read','input':{}}}})
        emit({'type':'assistant','parent_tool_use_id':'alias','message':{'id':'child-answer','content':[{'type':'text','text':' child final '},{'type':'thinking','thinking':' child reasoning '},{'type':'tool_use','id':'read','name':'Read','input':{'file_path':'/offline-fixture'}}]}})
        for _ in range(2):
            emit({'type':'user','parent_tool_use_id':'child','message':{'content':[{'type':'tool_result','tool_use_id':'read','content':'  7\tfirst\n  8\tsecond'}]}})
        emit({'type':'stream_event','parent_tool_use_id':'alias','event':{'type':'content_block_start','index':2,'content_block':{'type':'tool_use','id':'edit','name':'Edit','input':{}}}})
        emit({'type':'assistant','parent_tool_use_id':'alias','message':{'id':'child-edit','content':[
            {'type':'tool_use','id':'edit','name':'Edit','input':{'file_path':'/offline/edit.txt','old_string':'old\n','new_string':'new\n'}},
            {'type':'tool_use','id':'write','name':'Write','input':{'file_path':'/offline/new.txt','content':'created\n'}}]}})
        for _ in range(2):
            emit({'type':'user','parent_tool_use_id':'child','message':{'content':[
                {'type':'tool_result','tool_use_id':'edit','content':{'diff':'@@ fixture'}},
                {'type':'tool_result','tool_use_id':'write','content':'File created successfully'}]}})
        emit({'type':'stream_event','parent_tool_use_id':'alias','event':{'type':'content_block_start','index':3,'content_block':{'type':'tool_use','id':'grep','name':'Grep','input':{}}}})
        emit({'type':'stream_event','parent_tool_use_id':'alias','event':{'type':'content_block_start','index':4,'content_block':{'type':'tool_use','id':'fetch','name':'WebFetch','input':{}}}})
        emit({'type':'assistant','parent_tool_use_id':'alias','message':{'id':'child-search-fetch','content':[
            {'type':'tool_use','id':'grep','name':'Grep','input':{'pattern':'fixture'}},
            {'type':'tool_use','id':'glob','name':'Glob','input':{'pattern':'*.txt'}},
            {'type':'tool_use','id':'web','name':'WebSearch','input':{'query':'fixture docs'}},
            {'type':'tool_use','id':'fetch','name':'WebFetch','input':{'url':'https://offline.invalid/input','prompt':'fixture summary'}}]}})
        for _ in range(2):
            emit({'type':'user','parent_tool_use_id':'child','message':{'content':[
                {'type':'tool_result','tool_use_id':'grep','content':{'mode':'content','numFiles':1,'filenames':['/offline/a.txt'],'content':'fixture match','numMatches':2}},
                {'type':'tool_result','tool_use_id':'glob','content':{'durationMs':0.5,'numFiles':1,'filenames':['/offline/a.txt'],'truncated':False}},
                {'type':'tool_result','tool_use_id':'web','content':{'query':'output query','results':['offline annotation',{'tool_use_id':'hit','content':[{'title':'Fixture','url':'https://offline.invalid/doc'}]}],'durationSeconds':0.25}},
                {'type':'tool_result','tool_use_id':'fetch','content':{'url':'https://offline.invalid/output','bytes':12,'code':200,'codeText':'OK','result':'offline fetch result','durationMs':1.5}}]}})
        emit({'type':'assistant','parent_tool_use_id':'alias','message':{'id':'child-handback','content':[{'type':'tool_use','id':'handback','name':'SubagentHandback','input':{'message':' child report '}}]}})
        emit({'type':'user','parent_tool_use_id':'child','message':{'content':[{'type':'tool_result','tool_use_id':'handback','content':'ack'}]}})
        emit({'type':'assistant','parent_tool_use_id':'shell','message':{'id':'filtered','content':[{'type':'text','text':'filtered shell text'}]}})
        for tokens in [2000, 2000, 2001]:
            emit({'type':'system','subtype':'task_notification','task_id':'task','status':'completed','usage':{'total_tokens':tokens}})
        emit({'type':'result','subtype':'success','is_error':False,'session_id':native,'uuid':'result','result':'parent final'})
