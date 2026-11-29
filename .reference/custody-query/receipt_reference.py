"""Research-only compositional receipt and source-derived selection reference.

No product contract is changed. Native admission is the prior frozen compiler;
current closure is an oracle only after all candidate roots have been built.
The sparse map's fixed SHA-256 key space is explicit work, not a free trie term.
"""
from __future__ import annotations
import hashlib, json
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT, HistoryJournalAnchor,
    PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX, RecordSetRef, member_history_object_path,
    source_binding_proof_object_path, provenance_structure_identity, RecordPage,
    SourceMemberHistoryBindingProof,
)
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.archive_provenance import ArchiveProvenancePublication, ArchiveProvenancePublisher
from riverhog_core.services.collection_uploads import _sealed_provenance_object_json, _provenance_custody_object
from riverhog_protocol import CollectionUploadProvenanceCustodyObjectDocument
from riverhog_protocol.paths import validate_canonical_relpath
from tests.unit.archive_object_fixtures import MemoryArchiveStore

DOMAIN=b'riverhog-provenance-custody-map/v1\0'
PASS='generic-fixture-only-not-a-real-credential'

def cj(x):return canonical_json_bytes(x)
def sha(x):return hashlib.sha256(x).hexdigest()
def identity(x):return sha(cj(x))

@dataclass(frozen=True)
class Node:
    depth:int
    digest:str
    count:int
    left:object=None
    right:object=None
    key:str|None=None
    value:object=None

class SparseMap:
    """Canonical 256-bit sparse map, with persistent structural sharing."""
    def __init__(self,label):
        self.label=label;self.metrics=Counter();self.intern={}
        self.empty=tuple(self.hash(b'empty',{'depth':str(d)}) for d in range(257))
    def hash(self,tag,value):
        raw=cj(value);self.metrics['hash_calls']+=1;self.metrics['hash_octets']+=len(DOMAIN)+len(tag)+1+len(raw)
        return sha(DOMAIN+tag+b'\0'+raw)
    def keyhash(self,key):
        self.metrics['key_octets']+=len(key.encode());self.metrics['key_hashes']+=1
        return bytes.fromhex(self.hash(b'key',key))
    def ident(self,node,depth):return self.empty[depth] if node is None else node.digest
    def count(self,node):return 0 if node is None else node.count
    def leaf(self,key,value):
        digest=self.hash(b'leaf',{'key':key,'value':value})
        old=self.intern.get(digest)
        if old is not None:
            if old.key!=key or old.value!=value:raise ValueError('leaf collision')
            return old
        node=Node(256,digest,1,key=key,value=value);self.intern[digest]=node;self.metrics['interned_nodes']+=1;return node
    def branch(self,d,left,right):
        if left is None and right is None:return None
        obj={'depth':str(d),'left':self.ident(left,d+1),'left_count':str(self.count(left)),
             'right':self.ident(right,d+1),'right_count':str(self.count(right))}
        digest=self.hash(b'branch',obj);old=self.intern.get(digest)
        if old is not None:return old
        node=Node(d,digest,self.count(left)+self.count(right),left,right);self.intern[digest]=node;self.metrics['interned_nodes']+=1;return node
    def get(self,root,key):
        keybits=self.keyhash(key);node=root
        for d in range(256):
            self.metrics['lookup_path_steps']+=1
            if node is None:return None
            node=node.right if keybits[d//8]&(1<<(7-d%8)) else node.left
        if node is None:return None
        if node.key!=key:raise ValueError('path-key collision')
        return node.value
    def put(self,root,key,value):
        bits=self.keyhash(key);parents=[];node=root
        for d in range(256):
            bit=bool(bits[d//8]&(1<<(7-d%8)));parents.append((d,node,bit));self.metrics['update_path_steps']+=1
            node=None if node is None else node.right if bit else node.left
        if node is not None and node.key!=key:raise ValueError('path-key collision')
        if node is not None and node.value==value:return root
        current=None if value is None else self.leaf(key,value)
        for d,old,bit in reversed(parents):
            left=None if old is None else old.left
            right=None if old is None else old.right
            if bit:right=current
            else:left=current
            current=self.branch(d,left,right)
        return current
    def items(self,root):
        pending=[root]
        while pending:
            node=pending.pop()
            if node is None:continue
            self.metrics['enumerated_nodes']+=1
            if node.depth==256:yield node.key,node.value
            else:pending.extend((node.right,node.left))
    def commitment(self,root):
        return self.hash(b'root',{'count':str(self.count(root)),'node':self.ident(root,0)})
    def changed(self,old,new):
        """Source-created persistent-node diff; identical subtrees are skipped."""
        pending=[(old,new)]
        while pending:
            left,right=pending.pop();self.metrics['persistent_diff_pairs']+=1
            if left is right or (left is not None and right is not None and left.digest==right.digest):continue
            depth=left.depth if left is not None else right.depth
            if depth==256:
                key=right.key if right is not None else left.key
                yield key,None if left is None else left.value,None if right is None else right.value
            else:
                pending.append((None if left is None else left.left,None if right is None else right.left))
                pending.append((None if left is None else left.right,None if right is None else right.right))

@dataclass(frozen=True)
class Normal:
    base_key:str
    base:object
    delta:object

class SelectionCompiler:
    """Derive ordinary one-parent selection bases/deltas from admitted facts."""
    def __init__(self,admitted):
        self.c=admitted;self.maps=SparseMap('requirements');self.metrics=Counter()
        self.bases={'empty':None};self.base_parents={};self.normal={};self.in_progress=set();self.pages=defaultdict(list)
        self.root_uses=Counter()
        # Index actual source objects once; no selected closure is supplied.
        for path,raw in self.c.structures.items():
            value=json.loads(raw);self.metrics['structure_index_objects']+=1;self.metrics['structure_index_octets']+=len(raw)
            if value.get('format')=='riverhog-archive-record-page/v1':
                authority=RecordSetRef.from_mapping(value['authority'])
                self.pages[self.c.store.set_key(authority)].append(path)
        for h in self.c.histories.values():
            for root in h['roots']:
                if root.journal!=h['descriptor'].primary.journal:
                    self.root_uses[identity(root.journal.to_mapping())]+=1
                self.metrics['direct_roots_indexed']+=1
    def anchor_value(self,anchor):return {'kind':'journal','anchor':anchor.to_mapping()}
    def _selected(self,root,journal):
        value=self.maps.get(root,'j:'+journal)
        return None if value is None else HistoryJournalAnchor.from_mapping(value['anchor'])
    def add_journal(self,root,anchor,*,covered=None):
        pending=[anchor]
        while pending:
            selected=pending.pop();self.metrics['documentary_prefix_candidates']+=1
            current=self._selected(root,selected.journal_id);other=self._selected(covered,selected.journal_id) if covered is not None else None
            if other is not None and (current is None or other.through_sequence>current.through_sequence):current=other
            if current is not None and current.through_sequence>=selected.through_sequence:
                self.metrics['covered_prefix_candidates']+=1;continue
            # Complete source admission has independently authenticated every exact anchor.
            actual=self.c.entry_anchors.get((selected.journal_id,selected.through_sequence))
            if actual!=selected:raise ValueError('unadmitted exact prefix')
            root=self.maps.put(root,'j:'+selected.journal_id,self.anchor_value(selected))
            start=0 if current is None else current.through_sequence+1
            for seq in range(start,selected.through_sequence+1):
                self.metrics['original_entries_processed']+=1
                for target in self.c.adjacency[self.c.coverage_key(selected.journal_id,seq)]:
                    self.metrics['direct_incidence_examined']+=1
                    if target in self.c.prefixes:pending.append(self.c.prefixes[target])
        return root
    def add_structure(self,root,path):
        raw=self.c.structures[path];self.metrics['direct_structure_links']+=1
        self.metrics['structure_link_octets_hashed']+=len(raw)
        value={'kind':'structure','path':path,'bytes':str(len(raw)),'sha256':sha(raw)}
        old=self.maps.get(root,'s:'+path)
        if old is not None and old!=value:raise ValueError('changed immutable structure')
        return self.maps.put(root,'s:'+path,value)
    def own_structures(self,h):
        d=h['descriptor'];yield member_history_object_path(h['binding'].history_sha256)
        for authority in (d.roots,d.imports):
            yield from self.pages[self.c.store.set_key(authority)]
        imports=self.c.store.selected_set(d.imports)
        for imported in imports:yield source_binding_proof_object_path(imported.source_binding_proof_sha256)
    def normalize(self,history,extent):
        key=(history,extent)
        if key in self.normal:return self.normal[key]
        if key in self.in_progress:raise ValueError('history cycle')
        self.in_progress.add(key);h=self.c.histories[history];parents=h['imports']
        self.metrics['history_extent_compilations']+=1;self.metrics['direct_import_links']+=len(parents)
        if len(parents)>1:raise ValueError('research family requires one direct parent; no product rejection proposed')
        parent=self.normalize(parents[0][0].history_sha256,parents[0][1]) if parents else Normal('empty',None,None)
        roots=[r.journal for r in h['roots'] if extent==RETAINED_HISTORY_EXTENT or r.inclusion=='bound']
        common=[a for a in roots if a!=h['descriptor'].primary.journal and self.root_uses[identity(a.to_mapping())]>1]
        own=[a for a in roots if a not in common]
        base_key=identity({'parent':parent.base_key,'common':[a.to_mapping() for a in sorted(common,key=lambda a:identity(a.to_mapping()))]})
        if not common:base_key=parent.base_key
        if base_key not in self.bases:
            base=parent.base
            for anchor in common:base=self.add_journal(base,anchor)
            self.bases[base_key]=base;self.base_parents[base_key]=parent.base_key;self.metrics['shared_bases_built']+=1
        base=self.bases[base_key];delta=parent.delta
        for anchor in own:delta=self.add_journal(delta,anchor,covered=base)
        for path in self.own_structures(h):delta=self.add_structure(delta,path)
        value=Normal(base_key,base,delta);self.normal[key]=value;self.in_progress.remove(key);return value
    def early(self,member):
        h=self.c.histories[member['history']['history_sha256']];parents=h['imports']
        if len(parents)!=1:raise ValueError('finite early case needs one actual import')
        parent=self.normalize(parents[0][0].history_sha256,parents[0][1]);delta=parent.delta
        delta=self.add_journal(delta,h['descriptor'].primary.journal,covered=parent.base)
        authority=h['descriptor'].imports
        for path in self.pages[self.c.store.set_key(authority)]:delta=self.add_structure(delta,path)
        for imported in self.c.store.selected_set(authority):
            delta=self.add_structure(delta,source_binding_proof_object_path(imported.source_binding_proof_sha256))
        return Normal(parent.base_key,parent.base,delta)

class SealedLeaves:
    """Actual encrypted fixture objects and original maintained receipt bytes."""
    def __init__(self,admitted):
        self.c=admitted;self.store=MemoryArchiveStore();self.prefix='archives/research-custody'
        self.publisher=ArchiveProvenancePublisher(object_store=self.store,passphrase=PASS,scrypt_log_n=1)
        self.ranges={};self.leaves={};self.receipts={};self.metrics=Counter()
        self.history_bindings={member_history_object_path(h['binding'].history_sha256):h['binding'] for h in admitted.histories.values()}
        self.metrics['history_binding_index_rows']=len(self.history_bindings)
        self.metrics['history_binding_index_octets']=sum(len(p.encode())+len(cj(b.to_mapping())) for p,b in self.history_bindings.items())
    def publish(self,publication):
        path=publication.relative_path
        if path in self.leaves:
            item=self.leaves[path]
            if item['plaintext_sha256']!=publication.plaintext_sha256:raise ValueError('conflicting immutable object')
            self.metrics['existing_leaf_reuses']+=1;return item
        sealed=self.publisher.publish_object(publication);raw=_sealed_provenance_object_json(sealed)
        item=_provenance_custody_object(raw).model_dump(mode='json')
        self.leaves[path]=item;self.receipts[path]=raw.encode()
        self.metrics['sealed_selected_objects']+=1;self.metrics['sealed_selected_plaintext_octets']+=sealed.plaintext_bytes
        self.metrics['sealed_selected_ciphertext_octets']+=sealed.stored_bytes
        return item
    def range(self,journal,offset,size):
        key=(journal,offset,size)
        if key in self.ranges:self.metrics['exact_range_reuses']+=1;return self.ranges[key]
        raw=self.c.raw[journal][offset:offset+size]
        if len(raw)!=size or size<=0 or size>PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX:raise ValueError('invalid exact range')
        self.metrics['exact_ranges_read']+=1;self.metrics['exact_range_octets_read']+=size
        p=ArchiveProvenancePublication.from_journal_segment(archive_storage_prefix=self.prefix,content=raw)
        value=self.publish(p);self.ranges[key]=value;return value
    def structure(self,path):
        # Reuse is restricted to this exact immutable, admitted source owner.
        # Revalidation/current write fences remain outside this local adapter.
        if path in self.leaves:
            self.metrics['exact_structure_leaf_reuses']+=1;return self.leaves[path]
        raw=self.c.structures[path];identity_value=provenance_structure_identity(raw)
        self.metrics['structure_publication_validations']+=1;self.metrics['structure_publication_input_octets']+=len(raw)
        # Existing kind/path/content identity, through the maintained publisher.
        if identity_value.kind=='history':
            binding=self.history_bindings[path]
            publication=ArchiveProvenancePublication.from_member_history(archive_storage_prefix=self.prefix,binding=binding,content=raw)
        elif identity_value.kind=='record-page':
            publication=ArchiveProvenancePublication.from_record_page(archive_storage_prefix=self.prefix,page=RecordPage.from_json_bytes(raw))
        else:
            publication=ArchiveProvenancePublication.from_source_binding_proof(archive_storage_prefix=self.prefix,proof=SourceMemberHistoryBindingProof.from_json_bytes(raw))
        return self.publish(publication)

@dataclass(frozen=True)
class ObjectSet:
    root:object
    counts:object

class ReceiptCompiler:
    def __init__(self,selections,leaves):
        self.s=selections;self.leaves=leaves;self.maps=SparseMap('public-receipts');self.counts=SparseMap('private-refcounts')
        self.bases={};self.metrics=Counter()
    def adjust(self,state,item,delta):
        path=item['relative_path'];validate_canonical_relpath(path);old=self.counts.get(state.counts,path)
        if old is not None and old['item']!=item:raise ValueError('same path has conflicting receipt bytes')
        n=(0 if old is None else int(old['references']))+delta
        if n<0:raise ValueError('negative source multiplicity')
        count=self.counts.put(state.counts,path,None if n==0 else {'references':str(n),'item':item})
        public=self.maps.put(state.root,path,item if n else None)
        self.metrics['receipt_incidence_updates']+=1;return ObjectSet(public,count)
    def add_requirement(self,state,value):
        if value['kind']=='structure':return self.adjust(state,self.leaves.structure(value['path']),1)
        a=HistoryJournalAnchor.from_mapping(value['anchor'])
        for offset in range(0,a.prefix_bytes,PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX):
            state=self.adjust(state,self.leaves.range(a.journal_id,offset,min(PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX,a.prefix_bytes-offset)),1)
        return state
    def compile(self,normal):
        state=self.compile_basis(normal.base_key)
        for key,value in self.s.maps.items(normal.delta):
            self.metrics['private_requirement_items']+=1
            old=self.s.maps.get(normal.base,key)
            state=self.transition(state,old,value)
        return state
    def compile_basis(self,key):
        if key in self.bases:return self.bases[key]
        if key=='empty':self.bases[key]=ObjectSet(None,None);return self.bases[key]
        parent=self.s.base_parents[key];state=self.compile_basis(parent)
        for _,old,new in self.s.maps.changed(self.s.bases[parent],self.s.bases[key]):
            self.metrics['basis_requirement_changes']+=1;state=self.transition(state,old,new)
        self.bases[key]=state;return state
    def transition(self,state,old,value):
        if value is None:raise ValueError('ordinary source basis cannot delete a selected requirement')
        if value['kind']=='structure':
            if old is None:return self.add_requirement(state,value)
            if old!=value:raise ValueError('structure conflict')
            return state
        selected=HistoryJournalAnchor.from_mapping(value['anchor'])
        prior=None if old is None else HistoryJournalAnchor.from_mapping(old['anchor'])
        if prior is not None and prior.through_sequence>=selected.through_sequence:
            self.metrics['private_journal_already_covered']+=1;return state
        if prior is None:return self.add_requirement(state,value)
        # Exact partial segment replacement; full old segments survive.
        width=PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX;offset=(prior.prefix_bytes//width)*width
        if prior.prefix_bytes%width:
            state=self.adjust(state,self.leaves.range(prior.journal_id,offset,prior.prefix_bytes-offset),-1)
            self.metrics['old_partial_receipts_replaced']+=1
        for start in range(offset,selected.prefix_bytes,width):
            state=self.adjust(state,self.leaves.range(selected.journal_id,start,min(width,selected.prefix_bytes-start)),1)
        return state

class WitnessEncoder:
    """Canonical maximal unary spans; hash semantics stay the full sparse map."""
    def __init__(self,maps,leaves):self.maps=maps;self.leaves=leaves;self.records={};self.metrics=Counter()
    def encode(self,node):
        if node is None:return None
        if node.digest in self.records:self.metrics['shared_node_reuses']+=1;return node.digest
        if node.depth==256:
            raw=self.leaves.receipts[node.key]
            record={'kind':'leaf','depth':'256','key':node.key,'value':node.value,'sealed_receipt_json':raw.decode()}
        elif node.left is not None and node.right is not None:
            record={'kind':'branch','depth':str(node.depth),'left':self.encode(node.left),'left_count':str(node.left.count),
                    'right':self.encode(node.right),'right_count':str(node.right.count)}
        else:
            bits='';current=node
            while current.depth<256 and (current.left is None or current.right is None):
                bit=current.left is None;bits+='1' if bit else '0';current=current.right if bit else current.left
                self.metrics['unary_levels_encoded']+=1
            record={'kind':'span','depth':str(node.depth),'bits':bits,'child':self.encode(current),'count':str(current.count)}
        raw=cj(record);self.records[node.digest]=raw;self.metrics[record['kind']+'_records']+=1;self.metrics['record_octets']+=len(raw)
        return node.digest
    def seal(self):
        # Research format under existing immutable-object/encryption owner;
        # not registered as a product archive format.
        sealed={}
        for digest,raw in sorted(self.records.items()):
            p=ArchiveProvenancePublication(self.leaves.prefix,'research-custody-node-'+digest,'research-custody-witness',
                'custody/nodes/'+digest+'.json.age',raw,'research-custody-witness/v1')
            r=self.leaves.publisher.publish_object(p);sealed[digest]=json.loads(_sealed_provenance_object_json(r))
            self.metrics['sealed_witness_objects']+=1;self.metrics['witness_plaintext_octets']+=len(raw);self.metrics['witness_ciphertext_octets']+=r.stored_bytes
        return sealed

def verify_witness(roots,records,read_ciphertext,expected_generation,receipt_generation,*,expected_selections,receipt_selections,expected_commitments):
    """Independent hash/path/receipt/content verifier; no producer node objects.

    Expected selections must come from authenticated Native source selection;
    the research runner computes them before this call. A matching root alone
    is never selection/permission authority or proof of historical receiving.
    """
    if expected_generation!=receipt_generation:raise ValueError('destination generation differs')
    if expected_selections!=receipt_selections:raise ValueError('selected primary/import authority differs')
    if [(root,count) for _,root,count in roots]!=expected_commitments:raise ValueError('authenticated complete selection root differs')
    metrics=Counter();memo={};active=set()
    def hash_value(tag,value):
        raw=cj(value);metrics['hash_octets']+=len(DOMAIN)+len(tag)+1+len(raw);metrics['hash_calls']+=1
        return sha(DOMAIN+tag+b'\0'+raw)
    empty=tuple(hash_value(b'empty',{'depth':str(i)}) for i in range(257))
    def branch(depth,left,lc,right,rc):return hash_value(b'branch',{'depth':str(depth),'left':left,'left_count':str(lc),'right':right,'right_count':str(rc)})
    def record(digest):
        raw=records[digest];metrics['witness_record_parse_calls']+=1;metrics['witness_record_parse_octets']+=len(raw)
        return raw,json.loads(raw)
    def walk(digest,depth,path):
        if digest in active:raise ValueError('witness cycle')
        # A shared node must be reached at the same depth/prefix position.
        if digest in memo:
            result,old_depth,old_path=memo[digest]
            if (old_depth,old_path)!=(depth,path):raise ValueError('witness reused at another key position')
            metrics['node_reuses']+=1;return result
        raw,value=record(digest);metrics['witness_objects_read']+=1;metrics['witness_octets_read']+=len(raw)
        if cj(value)!=raw or int(value['depth'])!=depth:raise ValueError('noncanonical witness/depth')
        active.add(digest);kind=value['kind']
        allowed={'leaf':{'kind','depth','key','value','sealed_receipt_json'},
                 'branch':{'kind','depth','left','left_count','right','right_count'},
                 'span':{'kind','depth','bits','child','count'}}
        if kind not in allowed or set(value)!=allowed[kind] or value['depth']!=str(depth):raise ValueError('noncanonical witness schema')
        if kind=='leaf':
            if depth!=256:raise ValueError('leaf at nonleaf depth')
            key=value['key'];item=CollectionUploadProvenanceCustodyObjectDocument.model_validate(value['value']).model_dump(mode='json')
            if item['relative_path']!=key:raise ValueError('leaf path differs')
            actual_bits=''.join(f'{b:08b}' for b in bytes.fromhex(hash_value(b'key',key)))
            if actual_bits!=path:raise ValueError('leaf key routed incorrectly')
            original=value['sealed_receipt_json'].encode()
            metrics['original_receipt_hash_octets']+=len(original)
            if _provenance_custody_object(original.decode()).model_dump(mode='json')!=item:raise ValueError('saved original sealed receipt differs')
            validate_canonical_relpath(key)
            stored=json.loads(original);cipher=read_ciphertext(key)
            metrics['selected_ciphertext_hash_octets']+=len(cipher)
            if len(cipher)!=stored['stored_bytes'] or sha(cipher)!=stored['stored_sha256']:raise ValueError('sealed ciphertext differs')
            from riverhog_age import decrypt_age_scrypt
            plain=decrypt_age_scrypt(cipher,PASS)
            metrics['decryption_input_octets']+=len(cipher);metrics['selected_plaintext_hash_octets']+=len(plain)
            if len(plain)!=int(item['plaintext_bytes']) or sha(plain)!=item['plaintext_sha256']:raise ValueError('selected plaintext differs')
            result=(hash_value(b'leaf',{'key':key,'value':item}),1);metrics['selected_ciphertext_octets_verified']+=len(cipher)
        elif kind=='branch':
            if depth>=256:raise ValueError('branch below leaf')
            left,lc=walk(value['left'],depth+1,path+'0');right,rc=walk(value['right'],depth+1,path+'1')
            if lc<=0 or rc<=0 or (str(lc),str(rc))!=(value['left_count'],value['right_count']):raise ValueError('branch count differs')
            result=(branch(depth,left,lc,right,rc),lc+rc)
        elif kind=='span':
            bits=value['bits']
            if not bits or set(bits)-{'0','1'} or depth+len(bits)>256:raise ValueError('span shape differs')
            _,child_value=record(value['child'])
            if child_value['kind']=='span':raise ValueError('nonmaximal canonical span')
            child,count=walk(value['child'],depth+len(bits),path+bits)
            if str(count)!=value['count']:raise ValueError('span count differs')
            for d,bit in reversed(list(enumerate(bits,start=depth))):
                child=branch(d,empty[d+1] if bit=='1' else child,0 if bit=='1' else count,
                             child if bit=='1' else empty[d+1],count if bit=='1' else 0)
            result=(child,count)
        else:raise ValueError('unknown witness kind')
        if result[0]!=digest:raise ValueError('witness logical digest differs')
        active.remove(digest);memo[digest]=(result,depth,path);return result
    for node_digest,root_digest,count in roots:
        actual,n=walk(node_digest,0,'')
        if n!=count or hash_value(b'root',{'count':str(n),'node':actual})!=root_digest:raise ValueError('committed root/count differs')
    return dict(metrics)
