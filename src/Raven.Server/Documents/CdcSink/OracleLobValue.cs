using System;
using System.Collections.Generic;
using System.Text;

namespace Raven.Server.Documents.CdcSink;

/// <summary>
/// A CLOB, NCLOB or BLOB value as the log gives it in one transaction. It is known when it starts from a value set in
/// the transaction (an insert's EMPTY_CLOB(), a literal, NULL) or when its pieces cover it from the first character to
/// the length a trim sets; otherwise (an append, an overwrite of a part, a column the change leaves out) it is read from the table.
/// Offsets count characters for a CLOB, bytes for a BLOB, from 1, as DBMS_LOB does.
/// </summary>
internal sealed class OracleLobValue
{
    private readonly bool _binary;
    private readonly StringBuilder _text = new();
    private readonly List<byte> _bytes = new();

    // the parts known, [start, end) from 0, when the value before the transaction is not
    private readonly List<(long Start, long End)> _known = new();

    private bool _startKnown;
    private bool _isNull;
    private bool _spoiled;

    // the value's own length when the value before the transaction is not known: what the last trim set, moved on
    // by the writes after it. Not the length of the pieces put together so far, which can be shorter.
    private long? _trimmedLength;

    public OracleLobValue(bool binary) => _binary = binary;

    private long Length => _binary ? _bytes.Count : _text.Length;

    public bool IsKnown => _spoiled == false && (_isNull || _startKnown || (_trimmedLength is { } length && Covers(length)));

    public void Set(OracleRedoLiteral literal)
    {
        _text.Clear();
        _bytes.Clear();
        _known.Clear();
        _isNull = false;
        _trimmedLength = null;
        _startKnown = true;
        switch (literal.Kind)
        {
            case OracleRedoLiteralKind.Null:
                _isNull = true;
                break;
            case OracleRedoLiteralKind.Empty:
                break;
            case OracleRedoLiteralKind.Text when _binary == false:
                _text.Append(literal.Text);
                break;
            case OracleRedoLiteralKind.Hex when _binary:
                _bytes.AddRange(Convert.FromHexString(literal.Text));
                break;
            default:
                _spoiled = true;
                break;
        }
    }

    /// <summary>DBMS_LOB.WRITE: <paramref name="length"/> characters or bytes at <paramref name="offset"/> (from 1).</summary>
    public void Write(long offset, long length, OracleRedoLiteral piece)
    {
        var position = offset - 1;
        if (_binary)
        {
            if (piece.Kind != OracleRedoLiteralKind.Hex)
            {
                _spoiled = true;
                return;
            }

            var data = Convert.FromHexString(piece.Text);
            if (data.Length != length)
            {
                _spoiled = true;
                return;
            }

            FillTo(position);
            for (var i = 0; i < data.Length; i++)
            {
                if (position + i < _bytes.Count)
                    _bytes[(int)(position + i)] = data[i];
                else
                    _bytes.Add(data[i]);
            }
        }
        else
        {
            if (piece.Kind != OracleRedoLiteralKind.Text || piece.Text.Length != length)
            {
                _spoiled = true;
                return;
            }

            FillTo(position);
            for (var i = 0; i < piece.Text.Length; i++)
            {
                if (position + i < _text.Length)
                    _text[(int)(position + i)] = piece.Text[i];
                else
                    _text.Append(piece.Text[i]);
            }
        }

        _isNull = false;
        if (_startKnown)
            return;

        AddKnown(position, position + length);
        if (_trimmedLength is { } end && position + length > end)
            _trimmedLength = position + length;
    }

    /// <summary>DBMS_LOB.TRIM: the value's new length.</summary>
    public void Trim(long length)
    {
        if (Length > length)
        {
            if (_binary)
                _bytes.RemoveRange((int)length, (int)(Length - length));
            else
                _text.Length = (int)length;
        }

        if (_startKnown)
            return;

        _trimmedLength = length;
        for (var i = _known.Count - 1; i >= 0; i--)
        {
            if (_known[i].Start >= length)
                _known.RemoveAt(i);
            else if (_known[i].End > length)
                _known[i] = (_known[i].Start, length);
        }
    }

    public void Spoil() => _spoiled = true;

    public bool TryGetValue(out object value)
    {
        value = null;
        if (IsKnown == false)
            return false;
        if (_isNull == false)
            value = _binary ? _bytes.ToArray() : _text.ToString();
        return true;
    }

    // DBMS_LOB.WRITE past the end fills the gap with spaces (CLOB) or zero bytes (BLOB). That gap is known content only
    // from the value's own end on: what lies before it and was not written in this transaction stays unknown.
    private void FillTo(long position)
    {
        var length = Length;
        if (position > length)
        {
            if (_binary)
                _bytes.AddRange(new byte[position - length]);
            else
                _text.Append(' ', (int)(position - length));
        }

        if (_startKnown == false && _trimmedLength is { } end && position > end)
            AddKnown(end, position);
    }

    private void AddKnown(long start, long end)
    {
        _known.Add((start, end));
        _known.Sort((a, b) => a.Start.CompareTo(b.Start));
        for (var i = _known.Count - 1; i > 0; i--)
        {
            if (_known[i].Start <= _known[i - 1].End)
            {
                _known[i - 1] = (_known[i - 1].Start, Math.Max(_known[i - 1].End, _known[i].End));
                _known.RemoveAt(i);
            }
        }
    }

    private bool Covers(long length) => length == 0 || (_known.Count == 1 && _known[0].Start == 0 && _known[0].End >= length);
}
