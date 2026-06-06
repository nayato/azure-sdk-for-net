// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using Azure.Core.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using NUnit.Framework;

namespace Azure.Messaging.EventHubs.Tests
{
    /// <summary>
    ///   The suite of tests for the <see cref="EventData" />
    ///   class.
    /// </summary>
    ///
    [TestFixture]
    public class EventDataTests
    {
        /// <summary>
        ///   Verifies functionality of the <see cref="EventData" /> constructor.
        /// </summary>
        ///
        [Test]
        public void ConstructorDoesNotCreatePropertiesByDefault()
        {
            var eventData = new EventData(new BinaryData(Array.Empty<byte>()));

            Assert.That(eventData.GetRawAmqpMessage().HasSection(AmqpMessageSection.ApplicationProperties), Is.False, "The user properties should be created lazily.");
            Assert.That(GetSystemPropertiesBackingStore(eventData), Is.Null, "The system properties should be the static empty set.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData" /> constructor.
        /// </summary>
        ///
        [Test]
        public void ConstructorHonorsPropertiesWhenPassed()
        {
            var properties = new Dictionary<string, object>();
            var systemProperties = (IReadOnlyDictionary<string, object>)new Dictionary<string, object>();

            var eventData = new EventData(
                eventBody: new BinaryData(Array.Empty<byte>()),
                properties: properties,
                systemProperties: systemProperties);

            Assert.That(eventData.Properties, Is.EquivalentTo(properties), "The passed properties dictionary should have been used.");
            Assert.That(eventData.SystemProperties, Is.SameAs(systemProperties), "The system properties dictionary should have been used.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.Properties "/>
        ///   property.
        /// </summary>
        ///
        [Test]
        public void SystemPropertiesDictionaryIsLazilyCreated()
        {
            var eventData = new EventData(new BinaryData(Array.Empty<byte>()));
            eventData.SystemProperties.ContainsKey("fake");

            Assert.That(GetSystemPropertiesBackingStore(eventData), Is.Not.Null, "The system properties dictionary should have been crated on demand.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData" />
        ///   mutable properties.
        /// </summary>
        ///
        [Test]
        public void ReadingUnpopulatedMutablePropertiesDoesNotCreateTheSection()
        {
            var amqpMessage = new AmqpAnnotatedMessage(AmqpMessageBody.FromData(new[] { ReadOnlyMemory<byte>.Empty }));
            var eventData = new EventData(amqpMessage);

            Assert.That(eventData.MessageId, Is.Null, "The message identifier should not be populated.");
            Assert.That(amqpMessage.HasSection(AmqpMessageSection.Properties), Is.False, "Reading the message identifier should not create the section.");

            Assert.That(eventData.CorrelationId, Is.Null, "The correlation identifier should not be populated.");
            Assert.That(amqpMessage.HasSection(AmqpMessageSection.Properties), Is.False, "Reading the correlation identifier should not create the section.");

            Assert.That(eventData.ContentType, Is.Null, "The content type should not be populated.");
            Assert.That(amqpMessage.HasSection(AmqpMessageSection.Properties), Is.False, "Reading the content type should not create the section.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData" />
        ///   mutable properties.
        /// </summary>
        ///
        [Test]
        [TestCase(null)]
        [TestCase("")]
        public void DefaultingUnpopulatedMutablePropertiesDoesNotCreateTheSection(string defaultValue)
        {
            var amqpMessage = new AmqpAnnotatedMessage(AmqpMessageBody.FromData(new[] { ReadOnlyMemory<byte>.Empty }));
            var eventData = new EventData(amqpMessage);

            eventData.MessageId = null;
            Assert.That(amqpMessage.HasSection(AmqpMessageSection.Properties), Is.False, "Setting an empty value for the message identifier should not create the section.");
            Assert.That(eventData.MessageId, Is.Null, "The message identifier should not be populated.");

            eventData.CorrelationId = null;
            Assert.That(amqpMessage.HasSection(AmqpMessageSection.Properties), Is.False, "Setting an empty value for the correlation identifier should not create the section.");
            Assert.That(eventData.CorrelationId, Is.Null, "The correlation identifier should not be populated.");

            eventData.ContentType = null;
            Assert.That(amqpMessage.HasSection(AmqpMessageSection.Properties), Is.False, "Setting an empty value for the content type should not create the section.");
            Assert.That(eventData.ContentType, Is.Null, "The content type should not be populated.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData" />
        ///   mutable properties.
        /// </summary>
        ///
        [Test]
        public void MutablePropertySettersPopulateTheAmqpMessage()
        {
            var messageId = "message-id-value";
            var correlationId = "correlation-id-value";
            var contentType = "text/content-type";
            var amqpMessage = new AmqpAnnotatedMessage(AmqpMessageBody.FromData(new[] { ReadOnlyMemory<byte>.Empty }));
            var eventData = new EventData(amqpMessage);

            eventData.MessageId = messageId;
            Assert.That(amqpMessage.Properties.MessageId.ToString(), Is.EqualTo(messageId), "The AMQP message identifier should match.");

            eventData.CorrelationId = correlationId;
            Assert.That(amqpMessage.Properties.CorrelationId.ToString(), Is.EqualTo(correlationId), "The AMQP message correlation identifier should match.");

            eventData.ContentType = contentType;
            Assert.That(amqpMessage.Properties.ContentType, Is.EqualTo(contentType), "The AMQP message content type should match.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData" />
        ///   properties not related to idempotent publishing state.
        /// </summary>
        ///
        [Test]
        public void NonIdempotentStatePropertyAccessorsDeferToTheAmqpMessage()
        {
            var sequenceNumber = 123L;
            var offset = "456L";
            var enqueueTime = new DateTimeOffset(2015, 10, 27, 00, 00, 00, TimeSpan.Zero);
            var partitionKey = "fake-key";
            var lastSequence = 321L;
            var lastOffset = "654L";
            var lastEnqueue = new DateTimeOffset(2012, 03, 04, 08, 00, 00, TimeSpan.Zero);
            var lastRetrieve = new DateTimeOffset(2020, 01, 01, 05, 15, 37, TimeSpan.Zero);
            var message = CreateFullyPopulatedAmqpMessage(sequenceNumber, lastSequence, offset, lastOffset, partitionKey, enqueueTime, lastEnqueue, lastRetrieve);
            var eventData = new EventData(message);

            Assert.That(message.Body.TryGetData(out var messageBody), Is.True, "The message body should have been read.");
            Assert.That(eventData.EventBody.ToArray(), Is.EquivalentTo(messageBody.First().ToArray()), "The message body should match.");
            Assert.That(eventData.Properties, Is.EquivalentTo(message.ApplicationProperties), "The application properties should match.");
            Assert.That(eventData.OffsetString, Is.EqualTo(offset), "The offset should match.");
            Assert.That(eventData.SequenceNumber, Is.EqualTo(sequenceNumber), "The sequence number should match.");
            Assert.That(eventData.EnqueuedTime, Is.EqualTo(enqueueTime), "The enqueued time should match.");
            Assert.That(eventData.PartitionKey, Is.EqualTo(partitionKey), "The partition key should match.");
            Assert.That(eventData.LastPartitionOffset, Is.EqualTo(lastOffset), "The last offset should match.");
            Assert.That(eventData.LastPartitionSequenceNumber, Is.EqualTo(lastSequence), "The last sequence number should match.");
            Assert.That(eventData.LastPartitionEnqueuedTime, Is.EqualTo(lastEnqueue), "The last enqueued time should match.");
            Assert.That(eventData.LastPartitionPropertiesRetrievalTime, Is.EqualTo(lastRetrieve), "The last retrieval time should match.");
            Assert.That(eventData.MessageId, Is.EqualTo(message.Properties.MessageId.ToString()), "The message identifier should match.");
            Assert.That(eventData.CorrelationId, Is.EqualTo(message.Properties.CorrelationId.ToString()), "The correlation identifier should match.");
            Assert.That(eventData.ContentType, Is.EqualTo(message.Properties.ContentType), "The content type should match.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.BodyAsStream "/>
        ///   property.
        /// </summary>
        ///
        [Test]
        public void BodyAsStreamReturnsTheBody()
        {
            var eventData = new EventData(new BinaryData(new byte[] { 0x11, 0x22, 0x65, 0x78 }));

            using var eventDataStream = eventData.BodyAsStream;
            using var bodyStream = new MemoryStream();
            eventDataStream.CopyTo(bodyStream);

            var streamData = bodyStream.ToArray();
            Assert.That(streamData, Is.Not.Null, "There should have been data in the stream.");
            Assert.That(streamData, Is.EqualTo(eventData.EventBody.ToArray()), "The body data and the data read from the stream should agree.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.BodyAsStream "/>
        ///   property.
        /// </summary>
        ///
        [Test]
        public void BodyAsStreamAllowsAnEmptyBody()
        {
            var eventData = new EventData(new BinaryData(Array.Empty<byte>()));

            using var eventDataStream = eventData.BodyAsStream;
            using var bodyStream = new MemoryStream();
            eventDataStream.CopyTo(bodyStream);

            var streamData = bodyStream.ToArray();
            Assert.That(streamData, Is.Not.Null, "There should have been data in the stream.");
            Assert.That(streamData.Length, Is.EqualTo(0), "The stream should have contained no data.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.CommitPublishingState "/>
        ///   property.
        /// </summary>
        ///
        [Test]
        public void CommitPublishingSequenceNumberTransitionsState()
        {
            var expectedSequence = 8675309;

            var eventData = new EventData(new BinaryData(Array.Empty<byte>()))
            {
                PendingPublishSequenceNumber = expectedSequence
            };

            Assert.That(eventData.PendingPublishSequenceNumber, Is.EqualTo(expectedSequence), "The pending sequence number should have been set.");

            eventData.CommitPublishingState();

            Assert.That(eventData.PublishedSequenceNumber, Is.EqualTo(expectedSequence), "The published sequence number should have been set.");
            Assert.That(eventData.PendingPublishSequenceNumber, Is.EqualTo(default(int?)), "The pending sequence number should have been cleared.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.Clone" />
        ///   method.
        /// </summary>
        ///
        [Test]
        public void CloneProducesACopyWhenPropertyDictionariesAreSet()
        {
            var sourceEvent = new EventData(
                new BinaryData(new byte[] { 0x21, 0x22 }),
                new Dictionary<string, object> { { "Test", 123 } },
                new Dictionary<string, object> { { "System", "Hello" } },
                33334444,
                "666777",
                DateTimeOffset.Parse("2015-10-27T00:00:00Z"),
                "TestKey",
                111222,
                "999888",
                DateTimeOffset.Parse("2012-03-04T09:00:00Z"),
                DateTimeOffset.Parse("2003-09-27T15:00:00Z"),
                787878,
                987654);

            var clone = sourceEvent.Clone();
            Assert.That(clone, Is.Not.Null, "The clone should not be null.");
            Assert.That(clone.IsEquivalentTo(sourceEvent, true), Is.True, "The clone should be equivalent to the source event.");
            Assert.That(clone, Is.Not.SameAs(sourceEvent), "The clone should be a distinct reference.");
            Assert.That(object.ReferenceEquals(clone.Properties, sourceEvent.Properties), Is.False, "The clone's property bag should be a distinct reference.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.Clone" />
        ///   method.
        /// </summary>
        ///
        [Test]
        public void CloneProducesACopyWhenPropertyDictionariesAreNotSet()
        {
            var sourceEvent = new EventData(
                new BinaryData(new byte[] { 0x21, 0x22 }),
                null,
                null,
                33334444,
                "666777",
                DateTimeOffset.Parse("2015-10-27T00:00:00Z"),
                "TestKey",
                111222,
                "999888",
                DateTimeOffset.Parse("2012-03-04T09:00:00Z"),
                DateTimeOffset.Parse("2003-09-27T15:00:00Z"),
                787878,
                987654);

            var clone = sourceEvent.Clone();
            Assert.That(clone, Is.Not.Null, "The clone should not be null.");
            Assert.That(clone.IsEquivalentTo(sourceEvent, false), Is.True, "The clone should be equivalent to the source event.");
            Assert.That(clone, Is.Not.SameAs(sourceEvent), "The clone should be a distinct reference.");
        }

        /// <summary>
        ///   Verifies functionality of the <see cref="EventData.Clone" />
        ///   method.
        /// </summary>
        ///
        [Test]
        public void CloneIsolatesPropertyChanges()
        {
            var sourceEvent = new EventData(
                new BinaryData(new byte[] { 0x21, 0x22 }),
                new Dictionary<string, object> { { "Test", 123 } },
                new Dictionary<string, object> { { "System", "Hello" } },
                33334444,
                "666777",
                DateTimeOffset.Parse("2015-10-27T00:00:00Z"),
                "TestKey",
                111222,
                "999888",
                DateTimeOffset.Parse("2012-03-04T09:00:00Z"),
                DateTimeOffset.Parse("2003-09-27T15:00:00Z"),
                787878,
                987654);

            var clone = sourceEvent.Clone();
            Assert.That(clone, Is.Not.Null, "The clone should not be null.");
            Assert.That(clone.IsEquivalentTo(sourceEvent, true), Is.True, "The clone should be equivalent to the source event.");

            sourceEvent.Properties["Test"] = 999;
            sourceEvent.Properties.Add("New", "thing");
            Assert.That(clone.IsEquivalentTo(sourceEvent, true), Is.False, "The clone should no longer be equivalent to the source event; user properties were changed.");
        }

        /// <summary>
        ///   Verifies that application properties set through both EventData.Properties and
        ///   AmqpAnnotatedMessage.ApplicationProperties are retained through a simulated
        ///   send/receive round-trip, including DescribedType, AmqpSymbol, and special conversion types.
        /// </summary>
        ///
        [Test]
        public void ApplicationPropertiesArePreservedThroughRoundTrip()
        {
            var converter = new Amqp.AmqpMessageConverter();

            // Step 1: Create an EventData and populate ApplicationProperties through the underlying AmqpAnnotatedMessage.
            var sourceEvent = new EventData(new BinaryData(new byte[] { 0x11, 0x22, 0x33 }));
            var sourceMessage = sourceEvent.GetRawAmqpMessage();

            // Raw AMQP types through AmqpAnnotatedMessage
            sourceMessage.ApplicationProperties["intProp"] = 42;
            sourceMessage.ApplicationProperties["stringProp"] = "hello";
            sourceMessage.ApplicationProperties["longProp"] = 9876543210L;
            sourceMessage.ApplicationProperties["doubleProp"] = 3.14;
            sourceMessage.ApplicationProperties["boolProp"] = true;
            sourceMessage.ApplicationProperties["guidProp"] = Guid.Parse("12345678-1234-1234-1234-123456789abc");
            sourceMessage.ApplicationProperties["dateTimeProp"] = DateTime.Parse("2024-01-15T12:00:00Z").ToUniversalTime();
            sourceMessage.ApplicationProperties["byteProp"] = (byte)0xAB;
            sourceMessage.ApplicationProperties["shortProp"] = (short)1234;

            // DescribedType values (known conversions)
            sourceMessage.ApplicationProperties["uriDescribed"] = new DescribedType(
                (AmqpSymbol)"com.microsoft:uri", "https://example.com/test");
            sourceMessage.ApplicationProperties["dtoDescribed"] = new DescribedType(
                (AmqpSymbol)"com.microsoft:datetime-offset",
                DateTimeOffset.Parse("2024-06-15T10:30:00Z").UtcTicks);
            sourceMessage.ApplicationProperties["tsDescribed"] = new DescribedType(
                (AmqpSymbol)"com.microsoft:timespan",
                TimeSpan.FromHours(3).Ticks);

            // Unknown DescribedType (should pass through as-is)
            sourceMessage.ApplicationProperties["unknownDescribed"] = new DescribedType(
                (AmqpSymbol)"com.custom:mytype", "customPayload");

            // AmqpSymbol
            sourceMessage.ApplicationProperties["symbolProp"] = (AmqpSymbol)"my-symbol";

            // ArraySegment<byte> (binary)
            sourceMessage.ApplicationProperties["binaryProp"] = new ArraySegment<byte>(new byte[] { 0xDE, 0xAD });

            // Step 2: Set some properties through EventData.Properties (triggers conversion),
            // and overwrite some pre-existing properties.
            sourceEvent.Properties["userString"] = "world";
            sourceEvent.Properties["userInt"] = 999;
            sourceEvent.Properties["userUri"] = new Uri("https://user-set.example.com");
            sourceEvent.Properties["userDateTimeOffset"] = DateTimeOffset.Parse("2025-03-20T08:00:00Z");
            sourceEvent.Properties["userTimeSpan"] = TimeSpan.FromMinutes(45);
            sourceEvent.Properties["userBytes"] = new byte[] { 0xCA, 0xFE };

            // Overwrite a property that was set via AmqpAnnotatedMessage
            sourceEvent.Properties["intProp"] = 999;
            sourceEvent.Properties["stringProp"] = "overwritten";

            // Step 3: Simulate send - convert EventData to AmqpMessage
            using var amqpMessage1 = converter.CreateMessageFromEvent(sourceEvent);

            // Step 4: Simulate receive - convert AmqpMessage back to EventData
            var receivedEvent1 = converter.CreateEventFromMessage(amqpMessage1);
            var receivedMessage1 = receivedEvent1.GetRawAmqpMessage();

            // Verify all properties via EventData.Properties (converted view)
            Assert.That(receivedEvent1.Properties["intProp"], Is.EqualTo(999), "Overwritten int should reflect EventData value.");
            Assert.That(receivedEvent1.Properties["stringProp"], Is.EqualTo("overwritten"), "Overwritten string should reflect EventData value.");
            Assert.That(receivedEvent1.Properties["longProp"], Is.EqualTo(9876543210L), "Long property should survive round-trip.");
            Assert.That(receivedEvent1.Properties["doubleProp"], Is.EqualTo(3.14), "Double property should survive round-trip.");
            Assert.That(receivedEvent1.Properties["boolProp"], Is.EqualTo(true), "Bool property should survive round-trip.");
            Assert.That(receivedEvent1.Properties["guidProp"], Is.EqualTo(Guid.Parse("12345678-1234-1234-1234-123456789abc")), "Guid property should survive round-trip.");
            Assert.That(receivedEvent1.Properties["byteProp"], Is.EqualTo((byte)0xAB), "Byte property should survive round-trip.");
            Assert.That(receivedEvent1.Properties["shortProp"], Is.EqualTo((short)1234), "Short property should survive round-trip.");

            // Known described types should be converted to .NET types
            Assert.That(receivedEvent1.Properties["uriDescribed"], Is.EqualTo(new Uri("https://example.com/test")), "URI DescribedType should convert.");
            Assert.That(receivedEvent1.Properties["dtoDescribed"], Is.EqualTo(DateTimeOffset.Parse("2024-06-15T10:30:00Z")), "DateTimeOffset DescribedType should convert.");
            Assert.That(receivedEvent1.Properties["tsDescribed"], Is.EqualTo(TimeSpan.FromHours(3)), "TimeSpan DescribedType should convert.");

            // Unknown DescribedType should pass through
            Assert.That(receivedEvent1.Properties["unknownDescribed"], Is.InstanceOf<DescribedType>(), "Unknown DescribedType should pass through as-is.");
            var unknownDt1 = (DescribedType)receivedEvent1.Properties["unknownDescribed"];
            Assert.That(unknownDt1.Descriptor, Is.EqualTo((AmqpSymbol)"com.custom:mytype"));
            Assert.That(unknownDt1.Value, Is.EqualTo("customPayload"));

            // User-set properties
            Assert.That(receivedEvent1.Properties["userString"], Is.EqualTo("world"));
            Assert.That(receivedEvent1.Properties["userInt"], Is.EqualTo(999));
            Assert.That(receivedEvent1.Properties["userUri"], Is.EqualTo(new Uri("https://user-set.example.com")));
            Assert.That(receivedEvent1.Properties["userDateTimeOffset"], Is.EqualTo(DateTimeOffset.Parse("2025-03-20T08:00:00Z")));
            Assert.That(receivedEvent1.Properties["userTimeSpan"], Is.EqualTo(TimeSpan.FromMinutes(45)));
            Assert.That(receivedEvent1.Properties["userBytes"], Is.InstanceOf<byte[]>());
            Assert.That((byte[])receivedEvent1.Properties["userBytes"], Is.EquivalentTo(new byte[] { 0xCA, 0xFE }));

            // Binary property (ArraySegment<byte> or byte[])
            Assert.That(receivedEvent1.Properties["binaryProp"], Is.InstanceOf<byte[]>());
            Assert.That((byte[])receivedEvent1.Properties["binaryProp"], Is.EquivalentTo(new byte[] { 0xDE, 0xAD }));

            // Verify raw AmqpAnnotatedMessage properties (underlying AMQP representation)
            Assert.That(receivedMessage1.ApplicationProperties["unknownDescribed"], Is.InstanceOf<DescribedType>(),
                "Raw view should preserve unknown DescribedType.");

            // Step 5: Send the received message again (second round-trip)
            using var amqpMessage2 = converter.CreateMessageFromEvent(receivedEvent1);
            var receivedEvent2 = converter.CreateEventFromMessage(amqpMessage2);

            // Verify data consistency after second round-trip
            Assert.That(receivedEvent2.Properties["intProp"], Is.EqualTo(999), "Second round-trip: overwritten int.");
            Assert.That(receivedEvent2.Properties["stringProp"], Is.EqualTo("overwritten"), "Second round-trip: overwritten string.");
            Assert.That(receivedEvent2.Properties["longProp"], Is.EqualTo(9876543210L), "Second round-trip: long.");
            Assert.That(receivedEvent2.Properties["userUri"], Is.EqualTo(new Uri("https://user-set.example.com")), "Second round-trip: user URI.");
            Assert.That(receivedEvent2.Properties["uriDescribed"], Is.EqualTo(new Uri("https://example.com/test")), "Second round-trip: URI DescribedType.");
            Assert.That(receivedEvent2.Properties["dtoDescribed"], Is.EqualTo(DateTimeOffset.Parse("2024-06-15T10:30:00Z")), "Second round-trip: DateTimeOffset DescribedType.");
            Assert.That(receivedEvent2.Properties["tsDescribed"], Is.EqualTo(TimeSpan.FromHours(3)), "Second round-trip: TimeSpan DescribedType.");
            Assert.That(receivedEvent2.Properties["userDateTimeOffset"], Is.EqualTo(DateTimeOffset.Parse("2025-03-20T08:00:00Z")), "Second round-trip: user DateTimeOffset.");
            Assert.That(receivedEvent2.Properties["userTimeSpan"], Is.EqualTo(TimeSpan.FromMinutes(45)), "Second round-trip: user TimeSpan.");

            // Unknown DescribedType should still pass through after second round-trip
            Assert.That(receivedEvent2.Properties["unknownDescribed"], Is.InstanceOf<DescribedType>(), "Second round-trip: unknown DescribedType.");
            var unknownDt2 = (DescribedType)receivedEvent2.Properties["unknownDescribed"];
            Assert.That(unknownDt2.Descriptor, Is.EqualTo((AmqpSymbol)"com.custom:mytype"));
            Assert.That(unknownDt2.Value, Is.EqualTo("customPayload"));

            // AmqpSymbol should survive round-trips
            Assert.That(receivedEvent2.Properties.ContainsKey("symbolProp"), "Symbol property should be present after second round-trip.");
        }

        /// <summary>
        ///   Verifies that the ConvertedPropertyDictionary correctly shares state
        ///   with the underlying AmqpAnnotatedMessage.ApplicationProperties dictionary.
        /// </summary>
        ///
        [Test]
        public void PropertiesAndApplicationPropertiesShareUnderlyingState()
        {
            var eventData = new EventData(new BinaryData(new byte[] { 0x01 }));
            var rawMessage = eventData.GetRawAmqpMessage();

            // Set via AmqpAnnotatedMessage, read via EventData.Properties
            rawMessage.ApplicationProperties["rawKey"] = 42;
            Assert.That(eventData.Properties["rawKey"], Is.EqualTo(42), "Value set via raw should be readable through Properties.");

            // Set via EventData.Properties, read via AmqpAnnotatedMessage
            eventData.Properties["userKey"] = "hello";
            Assert.That(rawMessage.ApplicationProperties.ContainsKey("userKey"), Is.True, "Key set via Properties should exist in raw.");

            // Overwrite via Properties
            eventData.Properties["rawKey"] = 100;
            // The raw dictionary now has the AMQP representation of the .NET value
            Assert.That(rawMessage.ApplicationProperties["rawKey"], Is.EqualTo(100), "Overwritten value should be reflected in raw dict.");
        }

        /// <summary>
        ///   Creates a fully populated message with a consistent set of
        ///   test data and the specified set of system properties.
        /// </summary>
        ///
        /// <param name="sequenceNumber">The sequence number of the event; if null, this will not be populated.</param>
        /// <param name="lastSequenceNumber">The sequence number that was last enqueued in the partition; if null, this will not be populated.</param>
        /// <param name="offset">The offset of the event; if null, this will not be populated.</param>
        /// <param name="lastOffset">The offset that was last enqueued in the partition; if null, this will not be populated.</param>
        /// <param name="partitionKey">The partition key of the event; if null, this will not be populated.</param>
        /// <param name="enqueueTime">The time that the event was enqueued in the partition; if null, this will not be populated.</param>
        /// <param name="lastEnqueueTime">The time that an event was last enqueued in the partition; if null, this will not be populated.</param>
        /// <param name="lastRetrieveTime">The time that the information about the last event enqueued in the partition was reported; if null, this will not be populated.</param>
        ///
        /// <returns>The populated message.</returns>
        ///
        private static AmqpAnnotatedMessage CreateFullyPopulatedAmqpMessage(long sequenceNumber,
                                                                            long lastSequenceNumber,
                                                                            string offset,
                                                                            string lastOffset,
                                                                            string partitionKey,
                                                                            DateTimeOffset enqueueTime,
                                                                            DateTimeOffset lastEnqueueTime,
                                                                            DateTimeOffset lastRetrieveTime)
        {
            var body = AmqpMessageBody.FromData(new ReadOnlyMemory<byte>[] { new byte[] { 0x65, 0x66, 0x67, 0x68 } });
            var message = new AmqpAnnotatedMessage(body);

            // Header

            message.Header.DeliveryCount = 99;
            message.Header.Durable = true;
            message.Header.FirstAcquirer = true;
            message.Header.Priority = 123;
            message.Header.TimeToLive = TimeSpan.FromSeconds(10);

            // Properties

            message.Properties.AbsoluteExpiryTime = new DateTimeOffset(2015, 10, 27, 00, 00, 00, TimeSpan.Zero);
            message.Properties.ContentEncoding = "fake";
            message.Properties.ContentType = "test/unit";
            message.Properties.CorrelationId = new AmqpMessageId("red-5");
            message.Properties.CreationTime = new DateTimeOffset(2012, 03, 04, 08, 00, 00, 00, TimeSpan.Zero);
            message.Properties.GroupId = "mine!";
            message.Properties.GroupSequence = 555;
            message.Properties.MessageId = new AmqpMessageId("red-leader");
            message.Properties.ReplyTo = new AmqpAddress("amqps://some.namespace.com");
            message.Properties.ReplyToGroupId = "not-mine!";
            message.Properties.Subject = "We tried to copy an AMQP message.  You won't believe what happened next!";
            message.Properties.To = new AmqpAddress("https://some.url.com");
            message.Properties.UserId = new byte[] { 0x11, 0x22 };

            // Application Properties

            message.ApplicationProperties.Add("first", 1);
            message.ApplicationProperties.Add("second", "two");

            // Message Annotations

            message.MessageAnnotations.Add(AmqpProperty.SequenceNumber.ToString(), sequenceNumber);
            message.MessageAnnotations.Add(AmqpProperty.Offset.ToString(), offset);
            message.MessageAnnotations.Add(AmqpProperty.EnqueuedTime.ToString(), enqueueTime);
            message.MessageAnnotations.Add(AmqpProperty.PartitionKey.ToString(), partitionKey);

            // Delivery annotations

            message.DeliveryAnnotations.Add(AmqpProperty.PartitionLastEnqueuedSequenceNumber.ToString(), lastSequenceNumber);
            message.DeliveryAnnotations.Add(AmqpProperty.PartitionLastEnqueuedOffset.ToString(), lastOffset);
            message.DeliveryAnnotations.Add(AmqpProperty.PartitionLastEnqueuedTimeUtc.ToString(), lastEnqueueTime);
            message.DeliveryAnnotations.Add(AmqpProperty.LastPartitionPropertiesRetrievalTimeUtc.ToString(), lastRetrieveTime);

            return message;
        }

        /// <summary>
        ///   Retrieves the backing store for the System Properties dictionary from the Event Data
        ///   type, using its private field.
        /// </summary>
        ///
        /// <param name="eventData">The instance to read the field from.</param>
        ///
        /// <returns>The backing store for the <see cref="EventData.SystemProperties" /> set.</returns>
        ///
        private static IReadOnlyDictionary<string, object> GetSystemPropertiesBackingStore(EventData eventData) =>
            (IReadOnlyDictionary<string, object>)
                typeof(EventData)
                    .GetField("_systemProperties", BindingFlags.Instance | BindingFlags.NonPublic)
                    .GetValue(eventData);
    }
}
