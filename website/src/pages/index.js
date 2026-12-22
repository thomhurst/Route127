import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Heading from '@theme/Heading';
import Layout from '@theme/Layout';
import styles from './index.module.css';

const progress = 'https://github.com/thomhurst/Route127/issues/1';

// The first release, in the order that AGENTS.md lists it.
const stops = [
  {name: 'Queues, topics and subscriptions', detail: 'The entities your application already uses.'},
  {name: 'Settlement', detail: 'Peek-lock, receive-and-delete, lock renewal, dead-lettering and time-to-live.'},
  {name: 'Filters', detail: 'SQL and correlation filters.'},
  {name: 'Sessions', detail: 'Session locks and session state.'},
  {name: 'Timing and routing', detail: 'Scheduled messages, deferral, duplicate detection and auto-forwarding.'},
  {name: 'Transactions', detail: 'Including transactions that span entities.'},
  {name: 'Management API', detail: 'The HTTP API behind ServiceBusAdministrationClient.'},
  {name: 'AMQP over WebSockets', detail: 'For clients that cannot use the AMQP port.'},
];

export default function Home() {
  const artwork = useBaseUrl('/route127.svg');
  return (
    <Layout description="Lightweight, in-memory service bus emulators for development and testing. The first emulates Azure Service Bus.">
      <header className={styles.hero}>
        <div className="container">
          <Heading as="h1">Azure Service Bus, without Azure.</Heading>
          <p className={styles.lede}>
            Route127 is a lightweight, in-memory emulator for development and testing. It is being built so that your
            application keeps its official SDK and changes only its connection string.
          </p>
          <div className={styles.actions}>
            <Link className={styles.primary} to="/docs">Read the docs</Link>
            <Link className={styles.secondary} to={progress}>Follow progress</Link>
          </div>
        </div>
        <img
          className={styles.artwork}
          src={artwork}
          width="1280"
          height="440"
          alt="A red number 127 bus carrying envelopes, with more envelopes queueing at the bus stop"
        />
      </header>
      <main>
        <aside className={styles.status} aria-label="Project status">
          <div className="container">
            <p>
              <strong>Not in service yet.</strong> The server starts and reports its health, but it does not send or
              receive messages, and no image or package has been published.
            </p>
          </div>
        </aside>

        <section className={styles.section}>
          <div className="container">
            <Heading as="h2">Two ways to run it</Heading>
            <p className={styles.intro}>Both are planned, and both use the same broker and protocol code.</p>
            <div className={styles.ways}>
              <div>
                <Heading as="h3">Docker image</Heading>
                <p>
                  For any language. Designed as a drop-in replacement for Microsoft's emulator, with the same{' '}
                  <code>Config.json</code>, ports and connection string. It needs no SQL Server.
                </p>
              </div>
              <div>
                <Heading as="h3">NuGet package</Heading>
                <p>
                  Runs inside a .NET application's own process, mainly for tests. A test can control the broker's clock
                  through <code>TimeProvider</code>, so a lock can expire without waiting.
                </p>
              </div>
            </div>
          </div>
        </section>

        <section className={styles.section}>
          <div className="container">
            <Heading as="h2">Stops on the first release</Heading>
            <p className={styles.intro}>
              The planned features. <Link to={progress}>The tracking issue</Link> shows how far each one has got.
            </p>
            <ul className={styles.route}>
              {stops.map((stop) => (
                <li key={stop.name}>
                  <strong>{stop.name}</strong>
                  <span>{stop.detail}</span>
                </li>
              ))}
            </ul>
          </div>
        </section>

        <section className={styles.section}>
          <div className="container">
            <Heading as="h2">Not for production</Heading>
            <p className={styles.intro}>
              All state is in memory and is lost when Route127 stops. Where the behaviour of Azure Service Bus could not
              be confirmed, the <Link to="/docs/compatibility">compatibility page</Link> says so.
            </p>
          </div>
        </section>
      </main>
    </Layout>
  );
}
