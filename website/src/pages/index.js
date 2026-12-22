import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Heading from '@theme/Heading';
import Layout from '@theme/Layout';
import styles from './index.module.css';

const progress = 'https://github.com/thomhurst/Route127/issues/1';

// Short names for the first release. docs/intro.md has the full list.
const stops = [
  'Queues and topics',
  'Peek-lock and dead-lettering',
  'SQL and correlation filters',
  'Sessions',
  'Scheduling and deferral',
  'Duplicate detection',
  'Transactions',
  'Management API',
  'AMQP over WebSockets',
];

export default function Home() {
  const artwork = useBaseUrl('/route127.svg');
  return (
    <Layout description="Lightweight, in-memory service bus emulators for development and testing. The first emulates Azure Service Bus.">
      <header className={styles.hero}>
        <div className={styles.copy}>
          <Heading as="h1">Azure Service Bus, without Azure.</Heading>
          <p>
            A lightweight, in-memory emulator for development and testing. Keep your official SDK and change only the
            connection string.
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
        <p className={styles.status}>
          <strong>Not in service yet.</strong> It cannot send or receive messages, and nothing has been published.
        </p>

        <section className={styles.map}>
          <Heading as="h2">Stops on the first release</Heading>
          <ul>
            {stops.map((stop) => <li key={stop}>{stop}</li>)}
          </ul>
        </section>

        <section className={styles.facts}>
          <div>
            <Heading as="h2">Docker image</Heading>
            <p>
              For any language. Planned as a drop-in replacement for Microsoft's emulator, with the same{' '}
              <code>Config.json</code> and ports, and no SQL Server.
            </p>
          </div>
          <div>
            <Heading as="h2">NuGet package</Heading>
            <p>
              Planned for .NET tests. It runs inside the test process, and a test can move the broker's clock with{' '}
              <code>TimeProvider</code>.
            </p>
          </div>
          <div>
            <Heading as="h2">Not for production</Heading>
            <p>
              State is in memory and is lost on exit. The <Link to="/docs/compatibility">compatibility page</Link> lists
              behaviour that could not be confirmed.
            </p>
          </div>
        </section>
      </main>
    </Layout>
  );
}
