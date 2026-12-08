import { AuthForm, ConnectionBadge, SubmitForm, TaskList, UploadPanel } from "./components";
import { useDocuments, useSession, useTaskStream } from "./hooks";

export default function App() {
  const { token, email, signIn, signOut } = useSession();
  const { tasks, connection, addLocal } = useTaskStream(token, signOut); // an expired token signs out
  const { docs, error, add } = useDocuments(token);

  if (!token) return <main className="center"><AuthForm onSignedIn={signIn} /></main>;

  return (
    <>
      <header className="bar">
        <strong>Nexus</strong>
        <span className="spacer" />
        <ConnectionBadge state={connection} />
        <span className="muted">{email}</span>
        <button className="link" onClick={signOut}>Sign out</button>
      </header>
      <main className="layout">
        <aside>
          <UploadPanel token={token} onUploaded={add} />
          <SubmitForm token={token} docs={docs} onCreated={addLocal} />
          {error && <p role="alert" className="error">{error}</p>}
        </aside>
        <section>
          <h2>Tasks</h2>
          <TaskList token={token} tasks={tasks} docs={docs} />
        </section>
      </main>
    </>
  );
}
