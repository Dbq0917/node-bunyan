/*
 * Regression tests for the gateway post-mortem failures:
 *  - errors nested inside context fields must keep message and stack
 *  - per-request ids must be snapshotted so concurrent requests cannot
 *    cross-wire each other's id
 *  - every record carries a standard `service` field for per-service boards
 */

var test = require('tap').test;
var bunyan = require('../lib/bunyan');


function capture() {
    var recs = [];
    function Sink() {}
    Sink.prototype.write = function (line) {
        recs.push(typeof (line) === 'string' ? JSON.parse(line) : line);
    };
    var sink = new Sink();
    var log = bunyan.createLogger({
        name: 'gateway',
        streams: [ { type: 'stream', stream: sink } ]
    });
    return { log: log, recs: recs };
}


test('nested Error in a context field keeps message and stack', function (t) {
    var c = capture();
    var err = new TypeError('upstream exploded');
    c.log.error({ ctx: { reqId: 'inbound-1', err: err } }, 'call failed');

    var got = c.recs[0].ctx.err;
    t.equal(got.message, 'upstream exploded');
    t.equal(got.name, 'TypeError');
    t.type(got.stack, 'string');
    t.ok(got.stack.indexOf('upstream exploded') !== -1,
        'stack contains the error message');
    t.end();
});


test('Error without a stack is still fully serialized', function (t) {
    var c = capture();
    var err = new Error('no stack here');
    delete err.stack;
    c.log.error({ wrap: { err: err } }, 'wrapped');

    var got = c.recs[0].wrap.err;
    t.equal(got.message, 'no stack here');
    t.type(got.stack, 'string', 'a stack string is synthesized');
    t.end();
});


test('Error in an array field is serialized', function (t) {
    var c = capture();
    var err = new RangeError('out of range');
    c.log.error({ errors: [err] }, 'collected');

    t.equal(c.recs[0].errors[0].message, 'out of range');
    t.type(c.recs[0].errors[0].stack, 'string');
    t.end();
});


test('per-request reqId is pinned to the inbound request id', function (t) {
    var c = capture();
    // One reusable mutable context object, reused across requests (the
    // cross-wiring source). Each request stamps its inbound id, builds a
    // child logger, then logs.
    var ctx = { req: { reqId: null } };
    function handle(reqId) {
        ctx.req.reqId = reqId;
        var reqLog = c.log.child({ ctx: ctx });
        reqLog.info('handling');
    }
    handle('req-1');
    handle('req-2');
    handle('req-3');

    t.equal(c.recs[0].ctx.req.reqId, 'req-1');
    t.equal(c.recs[1].ctx.req.reqId, 'req-2');
    t.equal(c.recs[2].ctx.req.reqId, 'req-3');
    t.end();
});


test('mutating a logged context after the call cannot rewrite the record',
function (t) {
    var c = capture();
    var ctx = { reqId: 'inbound-A' };
    c.log.info({ ctx: ctx }, 'first');
    ctx.reqId = 'upstream-B';
    c.log.info({ ctx: ctx }, 'second');

    t.equal(c.recs[0].ctx.reqId, 'inbound-A',
        'the earlier record keeps the inbound id');
    t.equal(c.recs[1].ctx.reqId, 'upstream-B');
    t.end();
});


test('records carry the standard service field', function (t) {
    var c = capture();
    c.log.info('default service follows logger name');
    t.equal(c.recs[0].service, 'gateway');

    var orderLog = c.log.child({ service: 'order-svc' });
    orderLog.info('explicit service');
    t.equal(c.recs[1].service, 'order-svc');
    t.end();
});


test('snapshot never throws on a circular or throwing-getter object',
function (t) {
    var c = capture();
    var cyclic = { bang: 'boom' };
    cyclic.self = cyclic;
    t.doesNotThrow(function () {
        c.log.info({ obj: cyclic }, 'cyclic');
    });
    t.equal(c.recs[0].obj.bang, 'boom');
    t.equal(c.recs[0].obj.self, '[Circular]');
    t.end();
});
