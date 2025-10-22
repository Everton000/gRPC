var PROTO_PATH = __dirname + '/protos/stock_market.proto';

var fs = require('fs');
var readline = require('readline');
var grpc = require('@grpc/grpc-js');
var protoLoader = require('@grpc/proto-loader');
var grpcStatus = require('grpc-error-status');
var packageDefinition = protoLoader.loadSync(
    PROTO_PATH,
    {
        keepCase: true,
        longs: String,
        enums: String,
        defaults: true,
        oneofs: true
    });
var serviceConfig = fs.readFileSync('service_config.json', 'utf8');
var stock_market_proto = grpc.loadPackageDefinition(packageDefinition).stock_market;

function authInterceptor(options, nextCall) {
    var requester = (new grpc.RequesterBuilder())
        .withStart((metadata, listener, next) => {
            metadata.set('authorization', 'jwt-token');
            next(metadata, listener);
        })
        .build();

    return new grpc.InterceptingCall(nextCall(options), requester);
}

function loggingInterceptor(options, nextCall) {
    var requester = (new grpc.RequesterBuilder())
        .withStart((metadata, listener, next) => {
            listener = {
                onReceiveMessage: (message, next) => {
                    console.log('Intecepted message: ', JSON.stringify(message));
                    next(message);
                },
                onReceiveMetadata: (metadata, next) => {
                    console.log('Intecepted metada: ', JSON.stringify(metadata));
                    next(metadata);
                },
                onReceiveStatus: (status, next) => {
                    console.log('Intecepted status: ', JSON.stringify(status));
                    next(status);
                }
            };
            console.log('Client Metadata', metadata);
            next(metadata, listener);
        })
        .withSendMessage((message, next) => {
            console.log('Sending message: ', JSON.stringify(message));
            next(message);
        })
        .build();

    return new grpc.InterceptingCall(nextCall(options), requester);
}

var target = 'localhost:5131';
var client = new stock_market_proto.StockPrice(
    target,
    grpc.credentials.createInsecure(),
    {
        'grpc.service_config': serviceConfig,
        'interceptors': [authInterceptor, loggingInterceptor]
    }
);
    
var request = { symbol: 'PETR4'};
var deadline = new Date();
deadline.setSeconds(deadline.getSeconds() + 20);

function handleError(err) {
    if (err.metadata.internalRepr.has('grpc-status-details-bin')) {
        var errorDetails = grpcStatus.parse(err).toObject();
        console.log('Rich Error: ', JSON.stringify(errorDetails));
    } else {
        console.log('Standard error: ', err);
    }
}

function unary() {
    client.getStockPrice(request, {deadline}, function(err, response) {
        if (err) return handleError(err);
        console.log('[Unary] Preço da ação:', response);
    });
}

function serverStreaming() {
    var call = client.getStockPriceServerStreaming(request, {deadline});
    call.on('data', function(response) {
        console.log('[Server streaming] Preço da ação: ', response);
    });
    call.on('error', function(err) {
        handleError(err);
    });
    call.on('status', function(status) {
        console.log('Call finalizada com status: ', status);
    });
    call.on('end', function() {
        console.log('O server parou de transmitir mensagens.');
    });
}

function clientStreaming() {
    var call = client.updateStockPriceClientStreaming({ deadline }, function (err, response) {
        if (err) {
            handleError(err);
        } else {
            console.log('Server Streaming:', response);
        }
    });

    var fileStream = fs.createReadStream('data/stockprices.txt');
    var rl = readline.createInterface({ input: fileStream });

    rl.on('line', function (line) {
        var message = JSON.parse(line);
        call.write(message);
    });

    rl.on('close', function (line) {
        call.end();
    });
}

function bidirectionalStreaming() {
    var call = client.getStockPriceBidirectionalStreaming();
    call.on('data', function(response) {
        console.log('[Bidirectional streaming] Preço da ação: ', response);
    });
    call.on('error', function(err) {
        handleError(err);
    });
    call.on('status', function(status) {
        console.log('Call finalizada com status: ', status);
    });
    call.on('end', function() {
        console.log('O server parou de transmitir mensagens.');
    });

    var rl = readline.createInterface({
        input: process.stdin,
        prompt: 'Digite o símbolo da ação ou "sair" para sair:',
        output: process.stdout
    });

    rl.on('line', function (line) {
        if (line.toLowerCase() === 'sair') {
            rl.close();
            return;
        }
        var message = JSON.parse(line);
        call.write(message);
    });

    rl.on('close', function (line) {
        call.end();
    });
}

// unary();
// serverStreaming();
// clientStreaming();
bidirectionalStreaming();