"""Finite semantic-prefix residual through maintained MemberHistoryClosure.resolve_snapshot."""
from collections import defaultdict
import hashlib
import json
from pathlib import Path
from time import perf_counter

from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryStore
from riverhog_provenance import (
    BoundedSourceObserver, BytesSource, CanonicalCorpusValidator, MemberHistoryClosure,
    append_assertions, assertion, create_journal, external_reference, new_id, reference, validate_journal,
)

out=Path('/workspace/scratch/f496214196e9/growth-distinct-prefixes')
out.mkdir(exist_ok=False)
started=perf_counter()
observed=BoundedSourceObserver().observe(BytesSource(b'common exact selected prefix source'))
graph=observed.graph_fragment();who=observed.observer_agent_id
points=[];prefixes=[]
for index in range(4):
    value=assertion('extension',who,subject=reference(observed.state_id,'state'),
                    property='urn:test:distinct-original-prefix',value={'type':'text','value':f'point-{index}'})
    if index==0:
        graph['extensions']=[value]
        raw=create_journal(graph,recorded_by_agent_id=who)
    else:
        raw=append_assertions(raw,{'extensions':[value]},recorded_by_agent_id=who)
    with validate_journal(raw) as summary:
        points.append(external_reference(summary,value['id']))
        prefixes.append(HistoryJournalAnchor.from_mapping(summary.anchor))
common_raw=raw
(out/'common.jsonseq').write_bytes(common_raw)
rows=[]
for case,selected in (('repeated-prefix',[points[0]]*4),('distinct-prefixes',points)):
    agent=new_id()
    raw=create_journal({'agents':[assertion('agent',agent,id=agent,kind='software')],
        'extensions':[assertion('extension',agent,subject=point,property='urn:test:required-documentary-source',
            value={'type':'text','value':str(i)}) for i,point in enumerate(selected)]},recorded_by_agent_id=agent)
    (out/(case+'.jsonseq')).write_bytes(raw)
    reads=defaultdict(list);closed=[]
    with validate_journal(common_raw) as common, validate_journal(raw) as root, CanonicalCorpusValidator() as corpus:
        corpus.add(common);corpus.add(root)
        sources={common.journal_id:common_raw,root.journal_id:raw}
        def read(identity,end):
            payload=sources[identity] if end is None else sources[identity][:end]
            reads[identity].append({'end':end,'bytes':len(payload)})
            try:yield payload
            finally:closed.append((identity,end))
        with MemberHistoryClosure(MemberHistoryStore(lambda _path:()),read,member_role='member',reference_anchor=corpus.reference_anchor) as closure:
            closure.resolve_snapshot(HistoryJournalAnchor.from_mapping(root.anchor))
            snapshots=[anchor.to_mapping() for anchor in closure.snapshots()]
            assert len(closed)==sum(map(len,reads.values()))
        assert closure._connection_closed and closure._directory_removed
        corpus.validate()
        shared=reads[common.journal_id]
        expected=sum(p.prefix_bytes for p in prefixes) if case=='distinct-prefixes' else prefixes[0].prefix_bytes
        assert sum(item['bytes'] for item in shared)==expected
        assert len(shared)==(4 if case=='distinct-prefixes' else 1)
        rows.append({'case':case,'foreign_reference_count':4,'common_bytes':len(common_raw),
            'common_sha256':hashlib.sha256(common_raw).hexdigest(),
            'root_bytes':len(raw),'root_sha256':hashlib.sha256(raw).hexdigest(),
            'shared_reads':shared,'shared_returned_bytes':expected,'snapshots':snapshots,
            'all_original_readers_and_storage_received':True})
    assert common.storage_received and root.storage_received and corpus._connection_closed
result={'scope':'Maintained public resolve_snapshot on fixed authenticated local inputs with explicit admitted-corpus resolver. Counts the remaining distinct semantic-prefix reads; not a terminal catalog transaction or complete publication.',
    'source_manifest':json.loads(Path('/workspace/scratch/f496214196e9/growth-production-manifest.json').read_text()),
    'script_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
    'common_prefix_lengths':[anchor.prefix_bytes for anchor in prefixes],'rows':rows,
    'intrusive_elapsed_seconds':perf_counter()-started}
(out/'result.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps(result,indent=2))
