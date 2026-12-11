/*
 * Helper for durable-file.test.js: log a batch and exit naturally. The
 * DurableFileStream must drain its queue via the process `exit` hook.
 */

var bunyan = require('../lib/bunyan');

var p = process.argv[2];
var log = bunyan.createLogger({
    name: 'durable-exit',
    streams: [ { type: 'durable-file', path: p } ]
});

for (var i = 0; i < 1000; i++) {
    log.info({ i: i }, 'record %d', i);
}

// Do not call stream.end() or flushSync(): rely on the exit hook.
setImmediate(function () { process.exit(0); });
