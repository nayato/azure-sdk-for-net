// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#nullable enable

using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;

namespace Azure.Core.Amqp
{
    /// <summary>
    ///   Holds both the raw AMQP representation and the converted .NET representation
    ///   of a message property value.  Stored directly in the shared application-properties
    ///   dictionary so that both the <c>AmqpAnnotatedMessage</c> view (raw) and the
    ///   SDK view (converted) can read from the same backing store without duplication.
    ///   Implements <see cref="IAmqpSerializable"/> so that the AMQP encoder writes the
    ///   <see cref="Underlying"/> value when this object appears in a map.
    /// </summary>
    internal sealed class ConvertedValue : IAmqpSerializable
    {
        /// <summary>The raw AMQP value (e.g. DescribedType, ArraySegment&lt;byte&gt;).</summary>
        public object? Underlying { get; }

        /// <summary>The converted .NET value (e.g. DateTimeOffset, byte[]).</summary>
        public object? Converted { get; }

        public ConvertedValue(object? underlying, object? converted)
        {
            Underlying = underlying;
            Converted = converted;
        }

        // --- IAmqpSerializable ---

        int IAmqpSerializable.EncodeSize => AmqpEncoding.GetObjectEncodeSize(Underlying);

        void IAmqpSerializable.Encode(ByteBuffer buffer) => AmqpEncoding.EncodeObject(Underlying, buffer);

        void IAmqpSerializable.Decode(ByteBuffer buffer)
        {
            // Decode is not used; ConvertedValue is only created in-memory.
        }
    }
}
