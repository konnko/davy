defmodule Davy.Test.RedirectingBackend do
  @moduledoc """
  The in-memory backend whose file content lives at another address:
  `get_content/3` answers `{:redirect, url}` instead of the bytes.
  """
  @behaviour Davy.Backend

  alias Davy.Backend.InMemory

  @impl true
  def get_content(_auth, resource, _opts),
    do: {:redirect, "https://storage.example/" <> Enum.join(resource.path, "/")}

  @impl true
  defdelegate authenticate(conn), to: InMemory
  @impl true
  defdelegate resolve(auth, path), to: InMemory
  @impl true
  defdelegate get_properties(auth, resource, properties), to: InMemory
  @impl true
  defdelegate set_properties(auth, resource, operations), to: InMemory
  @impl true
  defdelegate put_content(auth, path, body, opts), to: InMemory
  @impl true
  defdelegate delete(auth, resource), to: InMemory
  @impl true
  defdelegate copy(auth, resource, dest_path, overwrite?), to: InMemory
  @impl true
  defdelegate move(auth, resource, dest_path, overwrite?), to: InMemory
  @impl true
  defdelegate create_collection(auth, path), to: InMemory
  @impl true
  defdelegate get_members(auth, resource), to: InMemory
end
