// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#nullable enable

using System.Collections;
using System.Collections.Generic;
using Azure.Core.Amqp.Shared;
using Microsoft.Azure.Amqp.Encoding;
using AmqpApplicationProperties = Microsoft.Azure.Amqp.Framing.ApplicationProperties;

namespace Azure.Core.Amqp
{
    /// <summary>
    ///   An <see cref="IDictionary{String, Object}"/> wrapper over the native
    ///   <see cref="Microsoft.Azure.Amqp.Framing.ApplicationProperties"/> that unwraps
    ///   <see cref="ConvertedValue"/> entries, returning the <see cref="ConvertedValue.Underlying"/>
    ///   (raw AMQP) side. Writes pass through directly.
    /// </summary>
    internal sealed class UnwrappingDictionary : IDictionary<string, object?>
    {
        private readonly AmqpApplicationProperties _appProps;

        public UnwrappingDictionary(AmqpApplicationProperties appProps)
        {
            _appProps = appProps;
        }

        private static object? Unwrap(object? value)
            => value is ConvertedValue cv ? cv.Underlying : value;

        public object? this[string key]
        {
            get => Unwrap(_appProps.Map[key]);
            set => _appProps.Map[key] = value;
        }

        public bool ContainsKey(string key) => _appProps.Map.TryGetValue<object>(key, out _);

        public bool TryGetValue(string key, out object? value)
        {
            if (_appProps.Map.TryGetValue<object>(key, out var raw))
            {
                value = Unwrap(raw);
                return true;
            }
            value = default;
            return false;
        }

        public void Add(string key, object? value) => _appProps.Map.Add(key, value!);
        public bool Remove(string key) => _appProps.Map.TryRemoveValue<object>(key, out _);

        public int Count => ((AmqpMap)_appProps.Map).Count;
        public bool IsReadOnly => false;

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

        public ICollection<object?> Values
        {
            get
            {
                AmqpMap map = _appProps.Map;
                var values = new List<object?>(map.Count);
                foreach (var pair in map)
                {
                    values.Add(Unwrap(pair.Value));
                }
                return values;
            }
        }

        public void Add(KeyValuePair<string, object?> item) => _appProps.Map.Add(item.Key, item.Value!);

        public bool Contains(KeyValuePair<string, object?> item) =>
            TryGetValue(item.Key, out var value) && Equals(value, item.Value);

        public bool Remove(KeyValuePair<string, object?> item)
        {
            if (Contains(item))
            {
                return Remove(item.Key);
            }
            return false;
        }

        public void Clear()
        {
            foreach (var pair in (AmqpMap)_appProps.Map)
            {
                _appProps.Map.TryRemoveValue<object>(pair.Key.ToString(), out _);
            }
        }

        public void CopyTo(KeyValuePair<string, object?>[] array, int arrayIndex)
        {
            foreach (var pair in (AmqpMap)_appProps.Map)
            {
                array[arrayIndex++] = new KeyValuePair<string, object?>(pair.Key.ToString(), Unwrap(pair.Value));
            }
        }

        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator()
        {
            foreach (var pair in (AmqpMap)_appProps.Map)
            {
                yield return new KeyValuePair<string, object?>(pair.Key.ToString(), Unwrap(pair.Value));
            }
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
