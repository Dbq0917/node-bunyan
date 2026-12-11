/*
 * Helper for durable-file.test.js: emit dense monotonic sequence numbers
 * continuously so the parent can SIGKILL this process mid-flight.
 */

var bunyan = require('../lib/bunyan');

var p = process.argv[2];
var log = bunyan.createLogger({
    name: 'durable-kill',
    streams: [ {
        type: 'durable-file',
        path: p,
        maxPendingRecords: 4
    } ]
});

var seq = 0;
function burst() {
    for (var i = 0; i < 200; i++) {
        log.info({ seq: seq++ }, 'rec');
    }
    setImmediate(burst);
}
burst();
