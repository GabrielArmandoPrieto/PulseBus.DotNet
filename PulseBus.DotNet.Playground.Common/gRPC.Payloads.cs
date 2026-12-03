using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace PulseBus.DotNet.Playground.Common.gRPC;

public sealed record OrderCreatedPayload(Guid OrderId, decimal Total);

public sealed record ProductTransactionsRequest(Guid ProductId);

public sealed record ProductTransactionDto(
    Guid TransactionId,
    Guid ProductId,
    decimal Amount,
    string Status,
    DateTime CreatedAtUtc);
