using Google.Protobuf.WellKnownTypes;
using Google.Rpc;
using Grpc.Core;
using StockMarket.Protos;
using System.Text.Json;

namespace StockMarket.Services;

public class StockPriceService(ILogger<StockPriceService> logger) : StockPrice.StockPriceBase
{
    private DateTime _openMarket = DateTime.UtcNow.Date.AddHours(9).AddMinutes(30);
    private DateTime _closeMarket = DateTime.UtcNow.Date.AddHours(17);

    // 1. Authentication: authorization
    // 2. Logging
    // 3. AddTraceId

    private static int _requestCount = 0;

    private void EnsureMarkerIsOpen()
    {
        //_requestCount++;
        //if (_requestCount <= 4)
        //{
        //    logger.LogInformation("Request número {count}: {time}", _requestCount, DateTime.UtcNow.TimeOfDay);
        //    throw new RpcException(new Grpc.Core.Status(StatusCode.Unavailable, "Serviço temporariamente indisponível."));
        //}
        //_requestCount = 0;

        //if (DateTime.UtcNow < _openMarket || DateTime.UtcNow > _closeMarket)
        //{
        //    throw new Google.Rpc.Status()
        //    {
        //        Code = (int)Code.FailedPrecondition,
        //        Message = "A bolsa de valores está fechada.",
        //        Details =
        //        {
        //            Any.Pack(new PreconditionFailure()
        //            {
        //                Violations =
        //                {
        //                    new PreconditionFailure.Types.Violation
        //                    {
        //                        Type = "INVALID_OPERATION_TIME",
        //                        Subject = "Stock Market",
        //                        Description = $"O mercado opera das {_openMarket:HH:mm} as {_closeMarket:HH:mm}."
        //                    }
        //                }
        //            })
        //        }
        //    }.ToRpcException();
        //}
    }

    private void ValidateStock(UpdateStockPriceRequest stock)
    {
        List<BadRequest.Types.FieldViolation> violations = new();

        if (stock.Price <= 0)
        {
            violations.Add(new BadRequest.Types.FieldViolation
            {
                Field = nameof(UpdateStockPriceRequest.Price),
                Description = "O preço da ação deve ser maior que zero."
            });
        }

        if (stock.Symbol.Length < 4 || stock.Symbol.Length > 5)
        {
            violations.Add(new BadRequest.Types.FieldViolation
            {
                Field = nameof(UpdateStockPriceRequest.Symbol),
                Description = "O código da ação deve ter entre 4 e 5 caracteres."
            });
        }

        if (violations.Count > 0)
        {
            throw new Google.Rpc.Status
            {
                Code = (int)Code.InvalidArgument,
                Message = "Request inválido.",
                Details =
                {
                    Any.Pack(new BadRequest
                    {
                        FieldViolations =
                        {
                            violations
                        }
                    })
                }
            }.ToRpcException();
        }
    }

    public override Task<StockResponse> GetStockPrice(StockRequest request, ServerCallContext context)
    {
        EnsureMarkerIsOpen();
        var random = new Random();
        var price = Math.Round(random.NextDouble() * (300 - 50) + 50, 2);

        var response = new StockResponse
        {
            Price = price,
            Symbol = request.Symbol,
            Timestamp = DateTimeOffset.UtcNow.ToUnixTimeSeconds()
        };

        logger.LogInformation("Consulta de preço para {acao}: $ {preco}", request.Symbol, price);

        return Task.FromResult(response);
    }

    public override async Task GetStockPriceServerStreaming(StockRequest request, IServerStreamWriter<StockResponse> responseStream, ServerCallContext context)
    {
        var deadline = context.Deadline.AddSeconds(-3);
        if (deadline < DateTime.UtcNow)
        {
            throw new RpcException(new Grpc.Core.Status(StatusCode.Cancelled, "Tempo limite insuficiente"));
        }
        while (!context.CancellationToken.IsCancellationRequested && DateTime.UtcNow < deadline)
        {
            await responseStream.WriteAsync(await GetStockPrice(request, context));
            await Task.Delay(2000);
        }
    }

    public override async Task<UpdateStockPriceResponse> UpdateStockPriceClientStreaming(IAsyncStreamReader<UpdateStockPriceRequest> requestStream, ServerCallContext context)
    {
        var prices = new List<string>();
        const int batchSize = 2;
        var count = 0;
        while (await requestStream.MoveNext(context.CancellationToken))
        {
            //EnsureMarkerIsOpen();

            var stock = requestStream.Current;
            ValidateStock(stock);
            logger.LogInformation("Novo preço para {Symbol}: $ {Price}", stock.Symbol, stock.Price);
            prices.Add(JsonSerializer.Serialize(stock));
            count++;

            if (count % batchSize == 0)
            {
                logger.LogInformation("Salvando batch.");
                await File.AppendAllLinesAsync("stockprices.txt", prices, context.CancellationToken);
                prices.Clear();
            }
        }

        await File.AppendAllLinesAsync("stockprices.txt", prices, context.CancellationToken);
        return new UpdateStockPriceResponse { Message = $"Foram recebidos {count} preços." };
    }

    public override async Task GetStockPriceBidirectionalStreaming(
        IAsyncStreamReader<StockRequest> requestStream,
        IServerStreamWriter<StockResponse> responseStream,
        ServerCallContext context)
    {
        while (await requestStream.MoveNext(context.CancellationToken))
        {
            var stock = requestStream.Current;
            await responseStream.WriteAsync(await GetStockPrice(stock, context));
        }
    }
}
