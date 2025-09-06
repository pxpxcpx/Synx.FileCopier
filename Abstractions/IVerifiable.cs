namespace Synx.FileCopier.Abstractions;

public interface IVerifiable
{
    object Content { get; }

    string Result { get; set; }
}