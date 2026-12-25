import http from 'node:http';

const server = http.createServer((req, res) => { req.resume(); res.end('ok'); });
server.listen(0, '127.0.0.1', () => process.send({ port: server.address().port }));
