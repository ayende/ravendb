using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Sparrow.Server;
using Voron.Data.Fixed;
using Voron.Exceptions;
using Voron.Impl;

namespace Voron.Data.Tables
{
    /// <summary>
    /// A fixed size index whose keys only grow (etags), with a delete buffer. A delete of a key whose leaf is cold adds the key
    /// to the buffer instead of writing that leaf, and every read skips the keys in the buffer. Their entries stay in the index,
    /// with storage ids that may be stale, until a drain removes them in key order.
    /// Both trees are in the same transaction, so a reader always sees them consistently.
    /// </summary>
    public readonly unsafe struct EtagTree
    {
        internal const string DeleteBufferSuffix = "/DeleteBuffer";
        internal const string DeleteBufferAllocatorSuffix = "/DeleteBuffer/Allocation";

        private readonly FixedSizeTree _index;
        private readonly FixedSizeTree _buffer;
        private readonly Slice _allocatorName;

        internal EtagTree(FixedSizeTree index, FixedSizeTree buffer, Slice allocatorName)
        {
            Debug.Assert(buffer.ValueSize == 0);
            _index = index;
            _buffer = buffer;
            _allocatorName = allocatorName;
        }

        // for comparing against deleting from the index directly
        internal static bool DisabledForBenchmark;

        internal FixedSizeTree Index => _index;

        internal FixedSizeTree DeleteBuffer => _buffer;

        public Slice Name => _index.Name;

        public long NumberOfEntries => _index.NumberOfEntries - _buffer.NumberOfEntries;

        public long NumberOfBufferedDeletes => _buffer.NumberOfEntries;

        public FixedSizeTree.IFixedSizeIterator Iterate(bool prefetch = false)
        {
            var it = _index.Iterate(prefetch);
            if (_buffer.NumberOfEntries == 0)
                return it;
            return new MaskedIterator(it, _buffer);
        }

        public bool Contains(long key)
        {
            return _index.Contains(key) && IsBuffered(key) == false;
        }

        public ByteStringContext.ExternalScope Read(long key, out Slice slice)
        {
            if (IsBuffered(key))
            {
                slice = new Slice();
                return new ByteStringContext<ByteStringMemoryCache>.ExternalScope();
            }

            return _index.Read(key, out slice);
        }

        private bool IsBuffered(long key) => _buffer.NumberOfEntries != 0 && _buffer.Contains(key);

        public long GetNumberOfEntriesAfter(long value, out long totalCount, Stopwatch overallDuration, EstimationAccuracy accuracy)
        {
            var entries = _index.GetNumberOfEntriesAfter(value, out totalCount, overallDuration, accuracy);
            if (_buffer.NumberOfEntries == 0)
                return entries;

            entries -= _buffer.GetNumberOfEntriesAfter(value, out var buffered, overallDuration, accuracy);
            totalCount -= buffered;
            return Math.Max(0, entries);
        }

        /// <summary>Adds the key, or overwrites its value. True when the key was not in the index (or only in the buffer).</summary>
        public bool Add(long key, Slice value)
        {
            if (_index.Add(key, value))
                return true;

            // the entry was there: a live key we just overwrote, or a deleted key that comes back
            if (_buffer.NumberOfEntries == 0)
                return false;
            var writer = _buffer.LeafSplitHandler as DeleteBufferWriter ?? CreateWriter(); // a delete may free a buffer page
            return writer.Unbuffer(key);
        }

        /// <summary>
        /// The leaf that a delete of <paramref name="key"/> would write, when the delete would not be buffered whatever the
        /// state of the transaction. For reading it ahead.
        /// </summary>
        public bool TryGetLeafWrittenByDelete(long key, out long leaf)
        {
            return _index.TryGetLeafPageNumber(key, out leaf, out _, out bool isFirstLeaf) && isFirstLeaf;
        }

        /// <summary>
        /// Deletes the key. A buffered delete does not check that the key is in the index; the drain does.
        /// False when the key is known to be missing. A <paramref name="direct"/> delete never uses the buffer: a range delete in
        /// key order writes each leaf once anyway.
        /// </summary>
        public bool Delete(long key, bool direct = false)
        {
            if (direct || DisabledForBenchmark ||
                _index.TryGetLeafPageNumber(key, out long leaf, out _, out bool isFirstLeaf) == false ||
                isFirstLeaf || // deletes from the head come in key order and empty whole leaves, they gain nothing from the buffer
                IsHot(_index.Llt, leaf))
            {
                return _index.Delete(key).NumberOfEntriesDeleted != 0;
            }

            var writer = _buffer.LeafSplitHandler as DeleteBufferWriter ?? CreateWriter();
            return writer.Buffer(key);
        }

        internal void EnsureBufferAllocator()
        {
            if (_buffer.LeafSplitHandler is not DeleteBufferWriter)
                CreateWriter();
        }

        private DeleteBufferWriter CreateWriter()
        {
            var writer = new DeleteBufferWriter(_index, _buffer, new NewPageAllocator(_index.Llt, _index.Parent, _allocatorName));
            _buffer.SetNewPageAllocator(writer.Allocator);
            _buffer.LeafSplitHandler = writer;
            return writer;
        }

        /// <summary>A leaf that this transaction already modified, or that is still in scratch, costs no extra write.</summary>
        internal static bool IsHot(LowLevelTransaction llt, long page) => llt.IsDirty(page) || llt.IsInScratch(page);

        /// <summary>Removes all the buffered deletes from the index.</summary>
        public void Drain()
        {
            if (_buffer.NumberOfEntries == 0)
                return;

            var writer = _buffer.LeafSplitHandler as DeleteBufferWriter ?? CreateWriter();
            writer.Apply(long.MaxValue);
        }

        public void ValidateTree_Forced()
        {
            _index.ValidateTree_Forced();
            _buffer.ValidateTree_Forced();
        }

        public override string ToString() => $"{Name} ({NumberOfEntries:#,#;;0} entries, {NumberOfBufferedDeletes:#,#;;0} buffered deletes)";

        /// <summary>
        /// The write side of a delete buffer, one per tree in a write transaction. It keeps the buffer within its size limit:
        /// before a buffer leaf splits, it applies the buffered keys whose index leaves are already hot. When the buffer takes
        /// its last allowed page, it finds and prefetches the index leaves of its lower half. It removes them when the buffer is
        /// full again, or when the transaction commits, whichever comes first.
        /// </summary>
        internal sealed class DeleteBufferWriter : FixedSizeTree.ILeafSplitHandler
        {
            // A buffer page holds about a thousand keys, and an index leaf about five hundred entries.
            // The limit keeps about 16 buffered keys per index leaf, and at least one allocator section.
            internal const int IndexPagesPerBufferPage = 64;

            private readonly FixedSizeTree _index;
            private readonly FixedSizeTree _buffer;
            private readonly LowLevelTransaction _llt;
            public readonly NewPageAllocator Allocator;

            private long _pendingDrainUpTo = -1; // exclusive, -1 when no drain is pending
            private bool _applying;

            [ThreadStatic]
            internal static long? MaxPagesForTesting;

            public DeleteBufferWriter(FixedSizeTree index, FixedSizeTree buffer, NewPageAllocator allocator)
            {
                _index = index;
                _buffer = buffer;
                _llt = index.Llt;
                Allocator = allocator;
            }

            public long MaxPages => MaxPagesForTesting ?? Math.Max(NewPageAllocator.NumberOfPagesInSection, _index.PageCount / IndexPagesPerBufferPage);

            public bool Buffer(long key)
            {
                return _buffer.Add(key);
            }

            public bool Unbuffer(long key)
            {
                return _buffer.Delete(key).NumberOfEntriesDeleted != 0;
            }

            public bool BeforeLeafSplit(FixedSizeTree<long> tree, long leafPageNumber)
            {
                Debug.Assert(ReferenceEquals(tree, _buffer));
                if (_applying)
                    return false;

                if (ApplyHotKeys(leafPageNumber))
                    return true;

                if (leafPageNumber == FixedSizeTree.EmbeddedLeaf)
                    return false; // the buffer moves to its first page

                var pages = _buffer.PageCount;
                var maxPages = MaxPages;
                if (pages + 1 > maxPages) // a split needs a new page, and the buffer is full
                {
                    if (_pendingDrainUpTo == -1)
                        PrepareDrain();
                    // the drain includes at least one key; if the keys below it are already gone, it removes nothing and is
                    // cleared, so the next pass scans the buffer again
                    Apply(_pendingDrainUpTo);
                    return true;
                }

                if (pages + 1 == maxPages && _pendingDrainUpTo == -1) // this split takes the last page
                {
                    PrepareDrain();
                    return true; // the scan used the search state of the buffer, which the split needs, so search again
                }

                return false;
            }

            // Growing the buffer dirties a new buffer page and its allocator bitmap. Applying keys whose index leaves are cold
            // costs one write per leaf, so up to this many cold leaves, applying is no more expensive than growing.
            internal const int MaxColdLeavesToApplyInsteadOfGrowing = 2;

            /// <summary>
            /// Applies the keys of the buffer leaf (or of the embedded buffer) whose index leaves are hot. If the other keys are in
            /// at most <see cref="MaxColdLeavesToApplyInsteadOfGrowing"/> index leaves, applies them too. True when it applied any.
            /// </summary>
            private bool ApplyHotKeys(long leafPageNumber)
            {
                var keys = ReadKeys(leafPageNumber);
                var hot = new List<long>();
                var cold = new List<long>();
                int coldLeaves = 0;
                long nextLeafFirstKey = long.MinValue;
                bool isHot = false;
                foreach (long key in keys)
                {
                    if (key >= nextLeafFirstKey) // the keys are sorted, so the keys of an index leaf are next to each other
                    {
                        isHot = _index.TryGetLeafPageNumber(key, out long indexLeaf, out nextLeafFirstKey, out _) == false || IsHot(_llt, indexLeaf);
                        if (isHot == false)
                            coldLeaves++;
                    }

                    (isHot ? hot : cold).Add(key);
                }

                if (coldLeaves <= MaxColdLeavesToApplyInsteadOfGrowing)
                {
                    hot.AddRange(cold);
                    hot.Sort();
                }

                if (hot.Count == 0)
                    return false;

                RemoveFromIndexAndBuffer(hot);
                return true;
            }

            private List<long> ReadKeys(long leafPageNumber)
            {
                var keys = new List<long>();
                if (leafPageNumber == FixedSizeTree.EmbeddedLeaf)
                {
                    using (var it = _buffer.Iterate())
                    {
                        if (it.Seek(long.MinValue))
                        {
                            do
                            {
                                keys.Add(it.CurrentKey);
                            } while (it.MoveNext());
                        }
                    }

                    return keys;
                }

                var leaf = _buffer.GetReadOnlyPage(leafPageNumber);
                for (int i = 0; i < leaf.NumberOfEntries; i++)
                {
                    if (leaf.IsTombstoned(i) == false)
                        keys.Add(leaf.GetKey(i));
                }

                return keys;
            }

            /// <summary>
            /// Finds the index leaves of the lowest buffered keys, up to half of the buffer, and starts reading them. Whole index
            /// leaves are taken, so a drain writes each of them once.
            /// </summary>
            internal void PrepareDrain()
            {
                var half = _buffer.NumberOfEntries / 2;
                var leaves = new List<long>();
                long covered = 0;
                long nextLeafFirstKey = long.MinValue;
                _pendingDrainUpTo = long.MaxValue;

                using (var it = _buffer.Iterate())
                {
                    if (it.Seek(long.MinValue) == false)
                        return;
                    do
                    {
                        long key = it.CurrentKey;
                        if (key >= nextLeafFirstKey)
                        {
                            if (covered > 0 && covered >= half)
                            {
                                _pendingDrainUpTo = key;
                                break;
                            }

                            if (_index.TryGetLeafPageNumber(key, out long indexLeaf, out nextLeafFirstKey, out _) == false)
                                nextLeafFirstKey = long.MaxValue;
                            else if (IsHot(_llt, indexLeaf) == false)
                                leaves.Add(indexLeaf);
                        }

                        covered++;
                    } while (it.MoveNext());
                }

                leaves.Sort();
                _llt.DataPager.MaybePrefetchMemory(_llt.DataPagerState, new PagesEnumerator(leaves));
                _llt.Transaction.RegisterPendingEtagDrain(this);
            }

            /// <summary>Removes the buffered keys below <paramref name="upTo"/> from the index and the buffer, in key order.</summary>
            public int Apply(long upTo)
            {
                _pendingDrainUpTo = -1;
                var keys = new List<long>();
                using (var it = _buffer.Iterate())
                {
                    if (it.Seek(long.MinValue) == false)
                        return 0;
                    do
                    {
                        if (it.CurrentKey >= upTo)
                            break;
                        keys.Add(it.CurrentKey);
                    } while (it.MoveNext());
                }

                RemoveFromIndexAndBuffer(keys);
                return keys.Count;
            }

            /// <summary>Applies a drain that is still pending, before the transaction commits.</summary>
            public void ApplyPending()
            {
                if (_pendingDrainUpTo != -1)
                    Apply(_pendingDrainUpTo);
            }

            private void RemoveFromIndexAndBuffer(List<long> keys)
            {
                _applying = true;
                try
                {
                    foreach (long key in keys)
                    {
                        if (_index.Delete(key).NumberOfEntriesDeleted == 0)
                            ThrowBufferedKeyNotInIndex(key);
                        _buffer.Delete(key);
                    }
                }
                finally
                {
                    _applying = false;
                }
            }

            [DoesNotReturn]
            private void ThrowBufferedKeyNotInIndex(long key)
            {
                throw new VoronErrorException($"Invalid index {_index.Name}: the delete buffer has the key {key}, but the index does not");
            }

            private struct PagesEnumerator(List<long> pages) : IEnumerator<long>
            {
                private int _index = -1;

                public bool MoveNext() => ++_index < pages.Count;

                public long Current => pages[_index];

                object IEnumerator.Current => Current;

                public void Reset() => _index = -1;

                public void Dispose()
                {
                }
            }
        }

        /// <summary>
        /// Steps through the index and skips the keys that are in the buffer. The buffer iterator follows the index iterator in
        /// the same direction, so a step costs O(1) more; a change of direction seeks the buffer again.
        /// </summary>
        private sealed class MaskedIterator : FixedSizeTree.IFixedSizeIterator
        {
            private readonly FixedSizeTree.IFixedSizeIterator _index;
            private readonly FixedSizeTree _bufferTree;
            private FixedSizeTree.IFixedSizeIterator _buffer;
            private Direction _direction;
            private bool _bufferHasCurrent;

            private enum Direction
            {
                None,
                Forward,
                Backward
            }

            public MaskedIterator(FixedSizeTree.IFixedSizeIterator index, FixedSizeTree bufferTree)
            {
                _index = index;
                _bufferTree = bufferTree;
            }

            private FixedSizeTree.IFixedSizeIterator BufferIterator => _buffer ??= _bufferTree.Iterate();

            private bool IsBufferedGoingForward(long key)
            {
                if (_direction != Direction.Forward)
                {
                    _direction = Direction.Forward;
                    _bufferHasCurrent = BufferIterator.Seek(key);
                }
                else if (_bufferHasCurrent && _buffer.CurrentKey < key)
                {
                    _bufferHasCurrent = _buffer.MoveNext();
                    if (_bufferHasCurrent && _buffer.CurrentKey < key)
                        _bufferHasCurrent = _buffer.Seek(key);
                }

                return _bufferHasCurrent && _buffer.CurrentKey == key;
            }

            private bool IsBufferedGoingBackward(long key)
            {
                if (_direction != Direction.Backward)
                {
                    _direction = Direction.Backward;
                    _bufferHasCurrent = BufferIterator.SeekBackward(key);
                }
                else if (_bufferHasCurrent && _buffer.CurrentKey > key)
                {
                    _bufferHasCurrent = _buffer.MovePrev();
                    if (_bufferHasCurrent && _buffer.CurrentKey > key)
                        _bufferHasCurrent = _buffer.SeekBackward(key);
                }

                return _bufferHasCurrent && _buffer.CurrentKey == key;
            }

            private bool SkipBufferedForward()
            {
                while (IsBufferedGoingForward(_index.CurrentKey))
                {
                    if (_index.MoveNext() == false)
                        return false;
                }

                return true;
            }

            private bool SkipBufferedBackward()
            {
                while (IsBufferedGoingBackward(_index.CurrentKey))
                {
                    if (_index.MovePrev() == false)
                        return false;
                }

                return true;
            }

            public bool Seek(long key) => _index.Seek(key) && SkipBufferedForward();

            public bool SeekBackward(long key) => _index.SeekBackward(key) && SkipBufferedBackward();

            public bool SeekToLast() => _index.SeekToLast() && SkipBufferedBackward();

            public bool MoveNext() => _index.MoveNext() && SkipBufferedForward();

            public bool MovePrev() => _index.MovePrev() && SkipBufferedBackward();

            public long CurrentKey => _index.CurrentKey;

            public byte* ValuePtr(out int valueSize) => _index.ValuePtr(out valueSize);

            public ByteStringContext.Scope Value(out Slice slice) => _index.Value(out slice);

            public ValueReader CreateReaderForCurrent() => _index.CreateReaderForCurrent();

            /// <summary>
            /// Skips <paramref name="count"/> entries that are not buffered. The index skips quickly over whole pages; then the
            /// buffered keys in the range it passed are counted, and skipped as well.
            /// </summary>
            public bool Skip(long count)
            {
                while (count != 0)
                {
                    long from = _index.CurrentKey;
                    if (_index.Skip(count) == false)
                        return false;
                    long to = _index.CurrentKey;
                    count = count > 0 ? CountBuffered(from + 1, to) : -CountBuffered(to, from - 1);
                }

                return true;
            }

            private long CountBuffered(long from, long to)
            {
                _direction = Direction.None; // the iterators of the buffer share its search state, so seek again after this
                long count = 0;
                using (var it = _bufferTree.Iterate())
                {
                    if (it.Seek(from) == false)
                        return 0;
                    do
                    {
                        if (it.CurrentKey > to)
                            break;
                        count++;
                    } while (it.MoveNext());
                }

                return count;
            }

            public void Dispose()
            {
                _index.Dispose();
                _buffer?.Dispose();
            }
        }
    }
}
