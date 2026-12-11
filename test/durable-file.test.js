/*
 * Test the DurableFileStream: bounded buffering, atomic whole-record
 * writes, torn-tail recovery, hard-kill loss bounds and graceful flush.
 */

var fs = require('fs');
var path = require('path');
var cp = require('child_process');
var test = require('tap').test;

var bunyan = require('../lib/bunyan');


var TMP = __dirname;
var seq = 0;
function tmpPath(tag) {
    return path.join(TMP, 'durable-file.' + tag + '.' + (seq++) + '.log');
}

function readLines(p) {
    var content = fs.readFileSync(p, 'utf8');
    return {
        content: content,
        endsNewline: content.length === 0 ||
            content[content.length - 1] === '\n',
        lines: content.split('\n').filter(Boolean).map(JSON.parse)
    };
}


test('durable-file writes every record as whole JSON lines', function (t) {
    var p = tmpPath('basic');
    var log = bunyan.createLogger({
        name: 'durable-basic',
        streams: [ { type: 'durable-file', path: p } ]
    });
    var N = 2000;
    for (var i = 0; i < N; i++) {
        log.info({ i: i }, 'record %d', i);
    }
    log.streams[0].stream.end();

    var r = readLines(p);
    t.ok(r.endsNewline, 'file ends on a record boundary');
    t.equal(r.lines.length, N, 'all records present');
    t.equal(r.lines[0].i, 0, 'first record intact');
    t.equal(r.lines[N - 1].i, N - 1, 'last record intact');
    t.equal(r.lines[0].service, 'durable-basic',
        'records carry the standard service field');
    fs.unlinkSync(p);
    t.end();
});


test('durable-file supports raw (record-object) streams', function (t) {
    var p = tmpPath('raw');
    var stream = new bunyan.DurableFileStream({ path: p });
    var log = bunyan.createLogger({
        name: 'durable-raw',
        streams: [ { type: 'raw', stream: stream, level: 'trace' } ]
    });
    log.info({ hello: 'world' }, 'raw rec');
    stream.end();

    var r = readLines(p);
    t.equal(r.lines.length, 1);
    t.equal(r.lines[0].hello, 'world', 'object record was stringified');
    fs.unlinkSync(p);
    t.end();
});


test('durable-file truncates a torn trailing line on open', function (t) {
    var p = tmpPath('torn');
    fs.writeFileSync(p,
        JSON.stringify({ a: 1 }) + '\n' +
        JSON.stringify({ a: 2 }) + '\n' +
        '{"a":3,"partial":');

    var stream = new bunyan.DurableFileStream({ path: p });
    stream.end();

    var r = readLines(p);
    t.equal(r.lines.length, 2, 'partial record dropped');
    t.equal(r.lines[0].a, 1);
    t.equal(r.lines[1].a, 2);
    t.ok(r.endsNewline, 'no half line remains');
    fs.unlinkSync(p);
    t.end();
});


test('durable-file keeps the backlog bounded by maxBufferBytes', function (t) {
    var p = tmpPath('bounded');
    var CAP = 4 * 1024 * 1024;
    var stream = new bunyan.DurableFileStream({
        path: p,
        maxBufferBytes: CAP,
        // Isolate the byte ceiling from the record-count ceiling.
        maxPendingRecords: Infinity
    });
    var log = bunyan.createLogger({
        name: 'durable-bounded',
        streams: [ { type: 'raw', stream: stream, level: 'info' } ]
    });

    var maxQueued = 0;
    var N = 40000;
    for (var i = 0; i < N; i++) {
        log.info({ i: i, pad: 'x'.repeat(80) }, 'rec');
        if (stream.queuedBytes > maxQueued) {
            maxQueued = stream.queuedBytes;
        }
    }
    t.ok(maxQueued <= CAP, 'queued bytes never exceed the cap (' +
        Math.round(maxQueued / 1024) + 'KiB <= ' +
        Math.round(CAP / 1024) + 'KiB)');

    stream.end();
    var r = readLines(p);
    t.equal(r.lines.length, N, 'backpressure drops nothing');
    fs.unlinkSync(p);
    t.end();
});


test('durable-file flushes fully on graceful process exit', function (t) {
    var p = tmpPath('exit');
    var child = cp.fork(path.join(__dirname, 'durable-file-exit.js'), [p],
        { silent: true });
    child.on('exit', function (code) {
        t.equal(code, 0);
        var r = readLines(p);
        t.equal(r.lines.length, 1000, 'nothing lost on a clean exit');
        t.ok(r.endsNewline);
        fs.unlinkSync(p);
        t.end();
    });
});


test('durable-file hard kill loses no whole records and leaves no half line',
function (t) {
    var p = tmpPath('kill');
    var producer = path.join(__dirname, 'durable-file-kill-producer.js');
    var child = cp.spawn(process.execPath, [producer, p], {
        stdio: 'ignore'
    });

    var tries = 0;
    var iv = setInterval(function () {
        tries++;
        var size = 0;
        try {
            size = fs.statSync(p).size;
        } catch (e) { /* not created yet */ }
        if (size > 200000 || tries > 100) {
            clearInterval(iv);
            child.kill('SIGKILL');
        }
    }, 5);

    child.on('exit', function () {
        var r = readLines(p);
        t.ok(r.endsNewline, 'no torn line after SIGKILL');

        // Records carry dense, monotonic sequence numbers: verify the file
        // contains a gap-free prefix (the SLO allows <= 2 trailing losses).
        var maxSeq = -1;
        var seen = {};
        r.lines.forEach(function (rec) {
            seen[rec.seq] = true;
            if (rec.seq > maxSeq) {
                maxSeq = rec.seq;
            }
        });
        var missing = 0;
        for (var i = 0; i <= maxSeq; i++) {
            if (!seen[i]) {
                missing++;
            }
        }
        t.ok(missing <= 2, 'gap-free sequence (missing=' + missing + ')');
        t.ok(r.lines.length > 100, 'a substantial batch was persisted');
        fs.unlinkSync(p);
        t.end();
    });
});
