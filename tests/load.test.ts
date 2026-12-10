import { test } from 'node:test';
import assert from 'node:assert/strict';
import { generateLoad,contentHash } from '../src/diagnostics/load-data.js';
import { LoadClock } from '../src/diagnostics/load-clock.js';

test('load input has exact change cardinality and reproduces bytes from seed at all supported volumes',()=>{
  for(const size of [3000,10000,100000])for(const percent of [0,1,100]){
    const data=generateLoad(size,percent,20261210);const repeated=generateLoad(size,percent,20261210);
    assert.equal(contentHash(data.targetCsv),contentHash(repeated.targetCsv));assert.equal(new Set(data.changed).size,size*percent/100);
    assert.equal(data.target.filter((n,i)=>n!==data.baseline[i]).length,size*percent/100);assert.equal(data.pages.length,size/500+1);
  }
  assert.notEqual(contentHash(generateLoad(3000,1,1).targetCsv),contentHash(generateLoad(3000,1,2).targetCsv));
});
test('virtual concurrent waits advance to deadlines rather than summing their duration',async()=>{
  const clock=new LoadClock(0);clock.active=1;const pump=clock.pump();
  const signal=new AbortController().signal;
  try{await Promise.all([clock.sleep(3000,signal),clock.sleep(1000,signal)]);assert.equal(clock.monotonic(),3000);}finally{clock.stop();await pump;}
});
