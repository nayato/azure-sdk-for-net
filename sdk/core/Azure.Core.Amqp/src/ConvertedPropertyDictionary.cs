// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#nullable enable

using System;
using System.Collections;
using System.Collections.Generic;
using Microsoft.Azure.Amqp.Encoding;
using AmqpApplicationProperties = Microsoft.Azure.Amqp.Framing.ApplicationProperties;

namespace Azure.Core.Amqp
{
    /// <summary>
    ///   An <see cref="IDictionary{String, Object}"/> wrapper that exposes the
    ///   <em>converted</em> (.NET) representation of AMQP property values.
    ///   The underlying <see cref="Microsoft.Azure.Amqp.Framing.ApplicationProperties"/>
    ///   may contain raw AMQP values or <see cref="ConvertedValue"/> instances; this
    ///   wrapper transparently returns the converted side.
    /// </summary>
    /// <remarks>
    ///   Used by <c>EventData.Properties</c> and <c>ServiceBusMessage.ApplicationProperties</c>.
    ///   Shares the same backing <see cref="Microsoft.Azure.Amqp.Framing.ApplicationProperties"/>
    ///   with <c>AmqpAnnotatedMessage.ApplicationProperties</c>.
    /// </remarks>
    public sealed class ConvertedPropertyDictionary : IDictionary<string, object>
    {
        private readonly AmqpApplicationProperties _appProps;

        internal ConvertedPropertyDictionary(AmqpApplicationProperties appProps)
        {
            _appProps = appProps ?? throw new ArgumentNullException(nameof(appProps));
        }

        // ----- Indexer -----

        /// <inheritdoc />
        public object this[string key]
        {
            get
            {
                if (!_appProps.Map.TryGetValue<object>(key, out var raw))
                {
                    throw new KeyNotFoundException($"The given key '{key}' was not present in the dictionary.");
                }
                return GetAndCache(key, raw);
            }
            set => SetConverted(key, value);
        }

        // ----- Key-level operations -----

        /// <inheritdoc />
        public bool ContainsKey(string key) => _appProps.Map.TryGetValue<object>(key, out _);

        /// <inheritdoc />
        public bool TryGetValue(string key, out object value)
        {
            if (_appProps.Map.TryGetValue<object>(key, out var raw))
            {
                value = GetAndCache(key, raw);
                return true;
            }

            value = default!;
            return false;
        }

        /// <inheritdoc />
        public void Add(string key, object value)
        {
            if (Shared.AmqpAnnotatedMessageConverter.TryCreateAmqpPropertyValueFromNetProperty(value, out var amqpValue))
            {
                _appProps.Map.Add(key, new ConvertedValue(amqpValue, value));
            }
            else
            {
                _appProps.Map.Add(key, new ConvertedValue(value, value));
            }
        }

        /// <inheritdoc />
        public bool Remove(string key) => _appProps.Map.TryRemoveValue<object>(key, out _);

        // ----- Collection-level operations -----

        /// <inheritdoc />
        public int Count => ((AmqpMap)_appProps.Map).Count;

        /// <inheritdoc />
        public bool IsReadOnly => false;

        /// <inheritdoc />
        public ICollection<string> Keys
        {
            get
            {
                AmqpMap map = _appProps.Map;
                var keys = new List<string>(map.Count);
                foreach (var pair in map)
                {
                    keys.Add(pair.Key.ToString());
                }
                return keys;
            }
        }

        /// <inheritdoc />
        public ICollection<object> Values
        {
            get
            {
                AmqpMap map = _appProps.Map;
                var values = new List<object>(map.Count);
                foreach (var pair in map)
                {
                    values.Add(PeekConverted(pair.Value));
                }
                return values;
            }
        }

        /// <inheritdoc />
        public void Add(KeyValuePair<string, object> item) => Add(item.Key, item.Value);

        /// <inheritdoc />
        public bool Contains(KeyValuePair<string, object> item) =>
            TryGetValue(item.Key, out var value) && Equals(value, item.Value);

        /// <inheritdoc />
        public bool Remove(KeyValuePair<string, object> item)
        {
            if (Contains(item))
            {
                return Remove(item.Key);
            }
            return false;
        }

        /// <inheritdoc />
        public void Clear()
        {
            foreach (var pair in (AmqpMap)_appProps.Map)
            {
                _appProps.Map.TryRemoveValue<object>(pair.Key.ToString(), out _);
            }
        }

        /// <inheritdoc />
        public void CopyTo(KeyValuePair<string, object>[] array, int arrayIndex)
        {
            foreach (var pair in (AmqpMap)_appProps.Map)
            {
                array[arrayIndex++] = new KeyValuePair<string, object>(pair.Key.ToString(), PeekConverted(pair.Value));
            }
        }

        // ----- Enumeration -----

        /// <inheritdoc />
        public IEnumerator<KeyValuePair<string, object>> GetEnumerator()
        {
            foreach (var pair in (AmqpMap)_appProps.Map)
            {
                yield return new KeyValuePair<string, object>(pair.Key.ToString(), PeekConverted(pair.Value));
            }
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        // ----- Helpers -----

        /// <summary>
        ///   Returns the converted value and caches it back into the shared map
        ///   as a <see cref="ConvertedValue"/>. Used by indexer and TryGetValue where
        ///   no active enumerator is at risk.
        /// </summary>
        private object GetAndCache(string key, object? raw)
        {
            if (raw is ConvertedValue cv)
            {
                return cv.Converted!;
            }

            if (!Shared.AmqpAnnotatedMessageConverter.TryCreateNetPropertyFromAmqpProperty(raw, out var converted))
            {
                converted = raw;
            }

            var entry = new ConvertedValue(raw, converted);
            _appProps.Map[key] = entry;
            return converted!;
        }

        /// <summary>
        ///   Returns the converted value without mutating the shared map.
        ///   Used during enumeration to avoid enumerator invalidation.
        /// </summary>
        private static object PeekConverted(object? raw)
        {
            if (raw is ConvertedValue cv)
            {
                return cv.Converted!;
            }

            if (!Shared.AmqpAnnotatedMessageConverter.TryCreateNetPropertyFromAmqpProperty(raw, out var converted))
            {
                converted = raw;
            }

            return converted!;
        }

        /// <summary>
        ///   Stores a user-set value wrapped in <see cref="ConvertedValue"/>
        ///   with both AMQP and .NET representations.
        /// </summary>
        private void SetConverted(string key, object value)
        {
            if (Shared.AmqpAnnotatedMessageConverter.TryCreateAmqpPropertyValueFromNetProperty(value, out var amqpValue))
            {
                _appProps.Map[key] = new ConvertedValue(amqpValue, value);
            }
            else
            {
                _appProps.Map[key] = new ConvertedValue(value, value);
            }
        }
    }
}
