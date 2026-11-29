"""Finite intrusive terminal-owner counts; no production-latency claim.

Run from pinned Riverhog repository root with its locked .venv Python.
"""
from __future__ import annotations
import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from time import perf_counter
from types import SimpleNamespace

sys.path.insert(0, str(Path.cwd()))
import pytest
from riverhog_archive_contracts import (
    MemberHistoryBuilder, MemberHistoryPrimary, MemberHistoryRoot, HistoryJournalAnchor,
)
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalRecord as Journal
from riverhog_core.services import collection_uploads as owner
from importlib.util import find_spec
from importlib import import_module
if find_spec("riverhog_core.services.upload_terminal_reference") is not None:
    import_module("riverhog_core.services.upload_terminal_reference")
assert Path(owner.__file__).resolve() == (Path.cwd()/"riverhog/src/riverhog_core/services/collection_uploads.py").resolve()
assert Path(import_module("riverhog_provenance.history").__file__).resolve() == (Path.cwd()/"packages/riverhog-provenance/src/riverhog_provenance/history.py").resolve()
from riverhog_protocol import MemberHistoryBindingBatchDocument
from riverhog_provenance import (
    BoundedSourceObserver, BytesSource, MemberHistoryClosure, append_assertions,
    assertion, create_journal, external_reference, new_id, reference, validate_journal,
)
from sqlalchemy import select
from tests.support.runtime_config import write_test_runtime_config
from tests.unit.test_collection_upload_preparation import _case
from tests.unit.test_collection_uploads import _bind_primary, _upload_provenance_journal
from tests.unit.test_finalization_claim_readiness import _seal
from tests.unit.test_imported_history_finalization import (
    _source_material, _observe_terminal, _prepare_terminal, _terminal,
)
from tests.unit.test_selected_upload_journal_prefix import _state


def ancestor(entries, padding):
    observed=BoundedSourceObserver().observe(BytesSource(b'common documentary ancestor'))
    graph=observed.graph_fragment();who=observed.observer_agent_id
    def fact(index):
        return assertion('extension',who,subject=reference(observed.state_id,'state'),
            property='urn:research:ancestor-documentary',
            value={'type':'text','value':str(index)+':'+'x'*padding})
    graph['extensions']=[fact(0)]
    raw=create_journal(graph,recorded_by_agent_id=who)
    with validate_journal(raw) as summary:
        point=external_reference(summary,observed.state_id)
    for index in range(1,entries):
        raw=append_assertions(raw,{'extensions':[fact(index)]},recorded_by_agent_id=who)
    with validate_journal(raw) as summary:
        anchor=HistoryJournalAnchor.from_mapping(summary.anchor)
    return SimpleNamespace(raw=raw,anchor=anchor,point=point)


def root_journal(point, references):
    who=new_id()
    raw=create_journal({
        'agents':[assertion('agent',who,id=who,kind='software')],
        'extensions':[
            assertion('extension',who,subject=point,property='urn:research:shared-ancestor',
                      value={'type':'text','value':f'fact-{i}'})
            for i in range(references)
        ],
    },recorded_by_agent_id=who)
    with validate_journal(raw) as summary:
        anchor=HistoryJournalAnchor.from_mapping(summary.anchor)
    return SimpleNamespace(raw=raw,anchor=anchor)


@contextmanager
def staged(directory, patch, *, members, roots, ancestors, entries, padding, references, imports, reuse_inputs=None):
    patch.setattr(owner,'_FINALIZATION_FILE_BATCH',1)
    if reuse_inputs is None:
        common=[ancestor(entries,padding) for _ in range(ancestors)]
        selected_roots=[root_journal(common[i%ancestors].point,references) for i in range(roots)]
    else:
        selection=json.loads((reuse_inputs/'selection.json').read_text())
        def restore(value,point=None):
            anchor=HistoryJournalAnchor.from_mapping(value)
            raw=(reuse_inputs/(anchor.journal_id.removeprefix('urn:uuid:')+'.jsonseq')).read_bytes()
            assert len(raw)==anchor.prefix_bytes and hashlib.sha256(raw).hexdigest()==anchor.prefix_sha256
            return SimpleNamespace(raw=raw,anchor=anchor,point=point)
        common=[restore(value,point) for value,point in zip(selection['ancestors'],selection['references'],strict=True)]
        selected_roots=[restore(value) for value in selection['roots']]
        assert len(common)==ancestors and len(selected_roots)==roots
    inherited=_source_material() if imports else None
    sources=[*common,*selected_roots]
    frozen=directory/'inputs';frozen.mkdir(parents=True)
    for source in sources:
        (frozen/(source.anchor.journal_id.removeprefix('urn:uuid:')+'.jsonseq')).write_bytes(source.raw)
    (frozen/'selection.json').write_text(json.dumps({
        'ancestors':[x.anchor.to_mapping() for x in common],
        'roots':[x.anchor.to_mapping() for x in selected_roots],
        'references':[x.point for x in common],
    },indent=2)+'\n')
    with _case(directory/'service','segment',artifact_count=members) as case:
        primaries=[_bind_primary(case.service,case.collection_id,format(i+1,'064x'),case.content)
                   for i in range(members)]
        for source in sources:
            _upload_provenance_journal(case.service,case.collection_id,source.anchor.journal_id,
                                      source.raw,hashlib.sha256(source.raw).hexdigest())
        if inherited:
            _upload_provenance_journal(case.service,case.collection_id,inherited.primary.journal.journal_id,
                                      inherited.raw,hashlib.sha256(inherited.raw).hexdigest())
            for raw in inherited.objects.values():case.service.stage_history_structure(case.collection_id,raw)
        bindings=[]
        for index,produced in enumerate(primaries):
            with MemberHistoryBuilder(
                artifact_id=produced.binding.artifact_id,bytes=len(case.content),
                sha256=hashlib.sha256(case.content).hexdigest(),
                primary=MemberHistoryPrimary.from_mapping({
                    'journal':produced.binding.journal.model_dump(mode='json'),
                    'delivery_association_id':produced.binding.delivery_association_id,
                }),
            ) as builder:
                if index==0:
                    for source in sources:builder.add_root(MemberHistoryRoot(source.anchor,'retained'))
                if inherited and index<imports:builder.add_import(inherited.imported)
                binding,_=builder.seal();bindings.append(binding)
                for raw in builder.objects():case.service.stage_history_structure(case.collection_id,raw)
                case.service.bind_member_histories(case.collection_id,MemberHistoryBindingBatchDocument.model_validate({'bindings':[binding.to_mapping()]}))
        _seal(case);claim=case.service._claim_due_finalization();assert claim is not None
        for _ in range(members+2):
            if not case.service._stage_next_member_histories(case.collection_id):break
        else:raise AssertionError('history staging did not terminate')
        case.claim=claim;case.members=members;case.primaries=primaries;case.histories=bindings
        case.common=common;case.selected_roots=selected_roots;case.inherited=inherited
        yield case


CASES={
 'base':dict(members=1,roots=1,ancestors=1,entries=1,padding=0,references=1,imports=0),
 'roots4':dict(members=1,roots=4,ancestors=1,entries=1,padding=0,references=1,imports=0),
 'bytes4k':dict(members=1,roots=1,ancestors=1,entries=1,padding=4096,references=1,imports=0),
 'roots4_bytes4k':dict(members=1,roots=4,ancestors=1,entries=1,padding=4096,references=1,imports=0),
 'entries4':dict(members=1,roots=1,ancestors=1,entries=4,padding=0,references=1,imports=0),
 'roots4_entries4':dict(members=1,roots=4,ancestors=1,entries=4,padding=0,references=1,imports=0),
 'refs4':dict(members=1,roots=1,ancestors=1,entries=1,padding=0,references=4,imports=0),
 'members2':dict(members=2,roots=1,ancestors=1,entries=1,padding=0,references=1,imports=0),
 'ancestry2':dict(members=1,roots=4,ancestors=2,entries=1,padding=0,references=1,imports=0),
 'imports1':dict(members=4,roots=1,ancestors=1,entries=1,padding=0,references=1,imports=1),
 'imports4':dict(members=4,roots=1,ancestors=1,entries=1,padding=0,references=1,imports=4),
}


def one(name,directory,reuse_inputs=None):
    directory.mkdir(parents=True,exist_ok=False)
    config=directory/'config';config.mkdir()
    clock=perf_counter()
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv('RIVERHOG_CONFIG',str(write_test_runtime_config(config,logging_enabled=False,progress_reporting_enabled=False)))
        patch.setenv('RIVERHOG_PROVENANCE_STATE_HOME',str(directory/'user-state'))
        with staged(directory,patch,reuse_inputs=reuse_inputs,**CASES[name]) as case:
            _prepare_terminal(case)
            with session_scope(case.factory) as session:
                journal_inputs=[{'id':r.journal_id,'bytes':r.bytes,'sha256':r.sha256} for r in session.scalars(select(Journal).where(Journal.collection_id==case.collection_id))]
            summary_calls=[];reference_calls=[]
            summary=MemberHistoryClosure.summary_at;reference_anchor=MemberHistoryClosure._reference_anchor
            def measured_summary(self,anchor):
                summary_calls.append(anchor.to_mapping());return summary(self,anchor)
            def measured_reference(self,ref):
                reference_calls.append(dict(ref));return reference_anchor(self,ref)
            patch.setattr(MemberHistoryClosure,'summary_at',measured_summary)
            patch.setattr(MemberHistoryClosure,'_reference_anchor',measured_reference)
            with _observe_terminal(case,patch) as observed:_terminal(case)
            assert _state(case)==(case.members,True,None)
            assert all(row['received'] and (row['exhausted'] if row['end'] is None else row['octets']==row['end']) for rr in observed.reads.values() for row in rr)
            assert all(s.storage_received for s in observed.summaries)
            assert all(o._connection_closed and o._directory_removed for o in observed.closures)
            assert all(o._closed and o._connection_closed and not o._owns_directory and not o._directory.exists() for o in observed.corpora)
            common_ids={x.anchor.journal_id for x in case.common}
            data={
                'case':name,'dimensions':CASES[name],'journal_inputs':journal_inputs,
                'input_matching':'Common ancestor/root bytes and anchors reused exactly; generated primary/import material geometry-matched.' if reuse_inputs else 'Fresh complete fixture with common/root bytes frozen in inputs.',
                'unique_journal_bytes':sum(x['bytes'] for x in journal_inputs),
                'common_journals':[{'id':x.anchor.journal_id,'bytes':len(x.raw),'sha256':hashlib.sha256(x.raw).hexdigest()} for x in case.common],
                'common_reads':{k:observed.reads[k] for k in common_ids},
                'common_returned_bytes':sum(r['octets'] for k in common_ids for r in observed.reads[k]),
                'all_journal_reads':dict(observed.reads),'all_returned_bytes':sum(r['octets'] for rr in observed.reads.values() for r in rr),
                'summary_calls':summary_calls,'reference_calls':reference_calls,
                'validation_calls':observed.validations,'native_advances':observed.advances,
                'import_fact_calls':observed.imports,'corpus_sources':observed.corpus_sources,
                'terminal_cpu_seconds':observed.thread_cpu_seconds,
                'terminal_intrusive_seconds':observed.elapsed_seconds,
                'all_readers_received':True,'all_snapshot_and_corpus_storage_received':True,
                'terminal_state':_state(case),'status':'completed-correct-terminal-diagnostic',
            }
    data['case_setup_and_diagnostic_seconds']=perf_counter()-clock
    (directory/'result.json').write_text(json.dumps(data,indent=2)+'\n')
    return data


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--cases',nargs='+',choices=CASES,default=list(CASES));p.add_argument('--reuse-inputs',type=Path);a=p.parse_args()
    a.output.mkdir(parents=True,exist_ok=True)
    metadata={'source_commit':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),'script_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'scope':'Maintained terminal catalog-finalization owner, actual staged canonical journals, SQLite/KDF1 test setup; intrusive counts, not complete encrypted publication latency.','cases':[]}
    for name in a.cases:
        row=one(name,a.output/name,None if a.reuse_inputs is None else a.reuse_inputs/name/'inputs');metadata['cases'].append(row)
        (a.output/'evidence.json').write_text(json.dumps(metadata,indent=2)+'\n')
        print(json.dumps({'case':name,'common_bytes':sum(x['bytes'] for x in row['common_journals']),'common_returned_bytes':row['common_returned_bytes'],'common_reads':sum(map(len,row['common_reads'].values())),'reference_calls':len(row['reference_calls']),'status':row['status']}),flush=True)

if __name__=='__main__':main()
