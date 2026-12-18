import http from 'k6/http';
import exec from 'k6/execution';
export const options={
 scenarios:{traffic:{executor:'constant-arrival-rate',rate:Number(__ENV.TPS||1000),
 timeUnit:'1s',duration:__ENV.DURATION||'1m',preAllocatedVUs:100,maxVUs:500}},
 summaryTrendStats:['p(50)','p(95)','p(99)','max']
};
export function setup(){return Date.now()}
export default function(start){
 const i=exec.scenario.iterationInTest, j=i%100, group=Math.floor(i/100);
 const card=j<6?'burst':j<8?'travel':j<14?'spend':'normal'+j;
 const transactionId=start+'-'+i;
 http.post('http://localhost:8082/api/v1/transactions',JSON.stringify({
 transactionId,cardId:card+start+'-'+group+'1234',accountId:'demo',merchantId:'store',
 merchantCategory:'food',amount:j===13?100:10,currency:'USD',latitude:j===7?50:0,
 longitude:0,eventTimestamp:new Date().toISOString()
 }),{headers:{'Content-Type':'application/json','Idempotency-Key':transactionId}});
}
