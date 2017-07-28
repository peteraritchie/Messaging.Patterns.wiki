# About
The Messaging.Patterns library provides implementations of Message.Primitive types to promote message/event-oriented design in .NET.  The main goal is to facilitate a composable message-oriented application by separating the responsibilities of routing message from handling/processing messages.

# Recipes
See also https://github.com/peteraritchie/Messaging.Primitives/wiki

See [Reference Messages](#reference-messages) for details of message used in these recipes.
## Log information about each message received
```csharp
// Use an instance of LoggingBus wherever IBus is needed
public class LoggingBus : Bus
{
	public override void Handle(IMessage message)
	{
		var stopwatch = Stopwatch.StartNew();
		var processingStartTime = DateTime.Now;
		try
		{
			base.Handle(message)
		}
		catch(Exception ex)
		{
			Trace.WriteLine($"Exception: {ex.Message}");
			throw;
		}
		Trace.WriteLine(
			$"Message type {message.GetType().Name} processed at " +
			"{processingStartTime}. " +
			"Time to process was {stopwatch.Elapsed}");
	}
}
```
## Forward a message type to an MSMQ queue
```csharp
public void ForwardMessagesToQueue(IBus bus, MessageQueue messageQueue)
{
	bus.AddHandler(
		new ActionConsumer<GetLastTradePriceCommand>(
			message=>messageQueue.Send(message)));
}
// bus.Handle(new GetLastTracePriceCommand{Symbol="MSFT"}) will
// now forward the message to MSMQ.
```
## Handle a GetLastTradePriceCommand, send an event when it is received, and an event when processing is completed or and event that exception occurred
```csharp
public class GetLastTradePriceCommandHandler :
	IConsumer<GetLastTradePriceCommand>,
	IProducer<GetLastTradePriceCommandReceivedEvent>,
	IProducer<GetLastTradePriceCommandCompletedEvent>,
	IProducer<GetLastTradePriceCommandExceptionErrorEvent>
{
	private IConsumer<GetLastTradePriceCommandReceivedEvent> 
		_receivedEventConsumer;
	private IConsumer<GetLastTradePriceCommandCompletedEvent> 
		_completedEventConsumer;
	private IConsumer<GetLastTradePriceCommandExceptionErrorEvent> 
		_errorEventConsumer;

	public void Handle(GetLastTradePriceCommand message)
	{
		var receivedConsumer = _receivedEventConsumer;
		receivedConsumer.Handle(
			new GetLastTradePriceCommandReceivedEvent(message));

		try
		{
			// processing of message hidden in here...
		}
		catch (Exception ex)
		{
			var errorEventConsumer = _errorEventConsumer;
			errorEventConsumer.Handle(
				new GetLastTradePriceCommandExceptionErrorEvent(
					message, ex));
			throw;
		}

		var processedConsumer = _completedEventConsumer;
		processedConsumer.Handle(
			new GetLastTradePriceCommandCompletedEvent(message));
	}

	public void AttachConsumer(
		IConsumer<GetLastTradePriceCommandReceivedEvent> consumer)
	{
		_receivedEventConsumer = consumer;
	}

	public void AttachConsumer(
		IConsumer<GetLastTradePriceCommandCompletedEvent> consumer)
	{
		_completedEventConsumer = consumer;
	}

	public void AttachConsumer(
		IConsumer<GetLastTradePriceCommandExceptionErrorEvent> consumer)
	{
		_errorEventConsumer = consumer;
	}
}
// assumes "bus.AddHandler(new GetLastTradePriceCommandHandler())" is called somewhere
```
## Reference Messages
```csharp
/// <summary> Command that models that a GetLastTradePrice command. </summary>
[Serializable]
public class GetLastTradePriceCommand : IMessage
{
	/// <summary><seealso cref="IMessage.CorrelationId"/></summary>
	public string CorrelationId { get; set; }
	/// <summary>The symbol name whose last trace price to retrieve.</summary>
	public string Symbol { get; set; }
}

/// <summary> Event that models that a GetLastTradePriceCommand 
/// message was received. </summary>
[Serializable]
public class GetLastTradePriceCommandReceivedEvent : IEvent
{
	public GetLastTradePriceCommandReceivedEvent(GetLastTradePriceCommand command)
	{
		CorrelationId = command.CorrelationId;
		OccurredDateTime = DateTime.UtcNow;
	}

	public string CorrelationId { get; set; }
	public DateTime OccurredDateTime { get; set; }
}

/// <summary> Event that models that a GetLastTradePriceCommand message was
/// processed completely. </summary>
[Serializable]
public class GetLastTradePriceCommandCompletedEvent : IEvent
{
	public GetLastTradePriceCommandCompletedEvent(
		GetLastTradePriceCommand command)
	{
		CorrelationId = command.CorrelationId;
		OccurredDateTime = DateTime.UtcNow;
	}

	public string CorrelationId { get; set; }
	public DateTime OccurredDateTime { get; set; }
}

/// <summary> Event that models that an exception occurred
/// while processing a GetLastTradePriceCommand message. </summary>
[Serializable]
public class GetLastTradePriceCommandExceptionErrorEvent : IEvent
{
	public GetLastTradePriceCommandExceptionErrorEvent(
		GetLastTradePriceCommand command, Exception ex)
	{
		CorrelationId = command.CorrelationId;
		OccurredDateTime = DateTime.UtcNow;
		Exception = ex;
	}

	public string CorrelationId { get; set; }
	public DateTime OccurredDateTime { get; set; }
	public Exception Exception { get; set; }
}
```
