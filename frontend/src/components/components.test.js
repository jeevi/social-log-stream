import React from 'react';
import { render, screen, waitFor, fireEvent } from '@testing-library/react';
import axios from 'axios';
import BrokerStatusGrid from './BrokerStatusGrid';
import ConsumerLoadChart from './ConsumerLoadChart';
import FaultToleranceControls from './FaultToleranceControls';
import PartitionLeadership from './PartitionLeadership';
import { API_BASE } from '../api';

jest.mock('axios', () => ({ get: jest.fn(), post: jest.fn() }));

// Recharts needs real layout sizes, which jsdom does not have.
jest.mock('recharts', () => {
  const React = require('react');
  const passthrough = (name) => ({ children }) => React.createElement('div', { 'data-testid': name }, children);
  return {
    ResponsiveContainer: passthrough('responsive'),
    BarChart: ({ data, children }) =>
      React.createElement('div', { 'data-testid': 'bar-chart', 'data-points': JSON.stringify(data) }, children),
    Bar: () => null,
    XAxis: () => null,
    YAxis: () => null,
    CartesianGrid: () => null,
    Tooltip: () => null,
  };
});

const BROKERS = [
  { id: 1, host: 'localhost', port: 9092, status: 'up' },
  { id: 2, host: 'localhost', port: 9093, status: 'down' },
];

beforeEach(() => {
  jest.clearAllMocks();
  jest.spyOn(console, 'error').mockImplementation(() => {});
});

afterEach(() => {
  console.error.mockRestore();
});

describe('BrokerStatusGrid', () => {
  it('shows every broker with its address and status', async () => {
    axios.get.mockResolvedValue({ data: { brokers: BROKERS } });
    render(<BrokerStatusGrid />);

    expect(await screen.findByText('Broker 1')).toBeInTheDocument();
    expect(screen.getByText('Broker 2')).toBeInTheDocument();
    expect(screen.getByText('localhost:9093')).toBeInTheDocument();
    expect(screen.getByText('up')).toBeInTheDocument();
    expect(screen.getByText('down')).toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledWith(`${API_BASE}/cluster/brokers`);
  });

  it('styles each broker card by its status', async () => {
    axios.get.mockResolvedValue({ data: { brokers: BROKERS } });
    const { container } = render(<BrokerStatusGrid />);
    await screen.findByText('Broker 1');
    expect(container.querySelector('.broker-up')).not.toBeNull();
    expect(container.querySelector('.broker-down')).not.toBeNull();
  });

  it('shows an error when the backend cannot be reached', async () => {
    axios.get.mockRejectedValue(new Error('Network Error'));
    render(<BrokerStatusGrid />);
    expect(await screen.findByText('Broker status unavailable')).toBeInTheDocument();
  });

  it('polls again on an interval and stops after unmount', () => {
    jest.useFakeTimers();
    axios.get.mockResolvedValue({ data: { brokers: [] } });
    const { unmount } = render(<BrokerStatusGrid />);
    expect(axios.get).toHaveBeenCalledTimes(1);
    jest.advanceTimersByTime(3000);
    expect(axios.get).toHaveBeenCalledTimes(2);
    unmount();
    jest.advanceTimersByTime(9000);
    expect(axios.get).toHaveBeenCalledTimes(2);
    jest.useRealTimers();
  });
});

describe('ConsumerLoadChart', () => {
  it('passes the consumer load to the chart', async () => {
    const consumers = [
      { consumer_id: 'consumer-0', events_processed: 12 },
      { consumer_id: 'consumer-1', events_processed: 7 },
    ];
    axios.get.mockResolvedValue({ data: { consumers } });
    render(<ConsumerLoadChart />);
    await waitFor(() =>
      expect(JSON.parse(screen.getByTestId('bar-chart').dataset.points)).toEqual(consumers)
    );
    expect(axios.get).toHaveBeenCalledWith(`${API_BASE}/consumers/load`);
  });

  it('shows an error when the request fails', async () => {
    axios.get.mockRejectedValue(new Error('boom'));
    render(<ConsumerLoadChart />);
    expect(await screen.findByText('Consumer load unavailable')).toBeInTheDocument();
  });
});

describe('PartitionLeadership', () => {
  const partitions = [
    { partition: 0, leader: 1, replicas: [1, 2, 3], in_sync_replicas: [1, 2, 3] },
    { partition: 1, leader: 2, replicas: [2, 3, 1], in_sync_replicas: [2, 3] },
    { partition: 2, leader: -1, replicas: [3, 1, 2], in_sync_replicas: [] },
  ];

  it('renders leaders, replicas and in-sync replicas', async () => {
    axios.get.mockResolvedValue({ data: { topic: 'events', partitions } });
    render(<PartitionLeadership />);

    expect(await screen.findByText('events')).toBeInTheDocument();
    expect(screen.getByText('Broker 1')).toBeInTheDocument();
    expect(screen.getByText('Broker 2')).toBeInTheDocument();
    expect(screen.getByText('2, 3')).toBeInTheDocument(); // shrunk ISR for partition 1
    expect(screen.getAllByRole('row')).toHaveLength(partitions.length + 1);
  });

  it('shows "No leader" while a partition is being re-elected', async () => {
    axios.get.mockResolvedValue({ data: { topic: 'events', partitions } });
    render(<PartitionLeadership />);
    expect(await screen.findByText('No leader')).toBeInTheDocument();
  });

  it('shows the backend error message', async () => {
    axios.get.mockResolvedValue({ data: { topic: 't', partitions: [], error: 'UnknownTopicOrPartitionError' } });
    render(<PartitionLeadership />);
    expect(await screen.findByText('UnknownTopicOrPartitionError')).toBeInTheDocument();
  });

  it('shows an error when the request fails', async () => {
    axios.get.mockRejectedValue(new Error('boom'));
    render(<PartitionLeadership />);
    expect(await screen.findByText('Partition leadership unavailable')).toBeInTheDocument();
  });
});

describe('FaultToleranceControls', () => {
  beforeEach(() => {
    axios.get.mockResolvedValue({ data: { brokers: BROKERS } });
  });

  it('only lets you stop a running broker and restart a stopped one', async () => {
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 1 (up)');

    const [stopUp, stopDown] = screen.getAllByRole('button', { name: 'Stop' });
    const [restartUp, restartDown] = screen.getAllByRole('button', { name: 'Restart' });
    expect(stopUp).toBeEnabled();
    expect(stopDown).toBeDisabled();
    expect(restartUp).toBeDisabled();
    expect(restartDown).toBeEnabled();
  });

  it('stops a broker and shows the result', async () => {
    axios.post.mockResolvedValue({ data: { success: true, message: 'Broker 1 stopped' } });
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 1 (up)');

    fireEvent.click(screen.getAllByRole('button', { name: 'Stop' })[0]);

    expect(await screen.findByText('Broker 1 stopped')).toBeInTheDocument();
    expect(axios.post).toHaveBeenCalledWith(`${API_BASE}/cluster/broker/1/stop`);
  });

  it('restarts a broker', async () => {
    axios.post.mockResolvedValue({ data: { success: true, message: 'Broker 2 restarted' } });
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 2 (down)');

    fireEvent.click(screen.getAllByRole('button', { name: 'Restart' })[1]);

    expect(await screen.findByText('Broker 2 restarted')).toBeInTheDocument();
    expect(axios.post).toHaveBeenCalledWith(`${API_BASE}/cluster/broker/2/start`);
  });

  it('simulates a random failure', async () => {
    axios.post.mockResolvedValue({ data: { success: true, message: 'Simulated failure: broker 3 stopped' } });
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 1 (up)');

    fireEvent.click(screen.getByRole('button', { name: /simulate random broker failure/i }));

    expect(await screen.findByText('Simulated failure: broker 3 stopped')).toBeInTheDocument();
    expect(axios.post).toHaveBeenCalledWith(`${API_BASE}/cluster/simulate-failure`);
  });

  it('shows the backend message when an action is refused', async () => {
    axios.post.mockRejectedValue({ response: { data: { message: 'Fault injection is disabled.' } } });
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 1 (up)');

    fireEvent.click(screen.getByRole('button', { name: /simulate random broker failure/i }));

    expect(await screen.findByText('Action failed: Fault injection is disabled.')).toBeInTheDocument();
  });

  it('falls back to the network error message', async () => {
    axios.post.mockRejectedValue(new Error('Network Error'));
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 1 (up)');

    fireEvent.click(screen.getAllByRole('button', { name: 'Stop' })[0]);

    expect(await screen.findByText('Action failed: Network Error')).toBeInTheDocument();
  });

  it('disables the controls while an action is running and refreshes brokers afterwards', async () => {
    let resolvePost;
    axios.post.mockReturnValue(new Promise((resolve) => { resolvePost = resolve; }));
    render(<FaultToleranceControls />);
    await screen.findByText('Broker 1 (up)');
    const getsBefore = axios.get.mock.calls.length;

    fireEvent.click(screen.getByRole('button', { name: /simulate random broker failure/i }));
    expect(screen.getByRole('button', { name: /simulate random broker failure/i })).toBeDisabled();

    resolvePost({ data: { message: 'done' } });
    await screen.findByText('done');
    expect(screen.getByRole('button', { name: /simulate random broker failure/i })).toBeEnabled();
    await waitFor(() => expect(axios.get.mock.calls.length).toBeGreaterThan(getsBefore));
  });
});
