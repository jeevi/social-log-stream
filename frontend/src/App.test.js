import React from 'react';
import { render, screen, waitFor } from '@testing-library/react';
import axios from 'axios';
import App from './App';
import { API_BASE } from './api';

jest.mock('axios', () => ({ get: jest.fn(), post: jest.fn() }));

// The cluster panels have their own tests; stub them so these tests are about the page itself.
jest.mock('./components/BrokerStatusGrid', () => () => <div>broker-grid</div>);
jest.mock('./components/ConsumerLoadChart', () => () => <div>consumer-chart</div>);
jest.mock('./components/FaultToleranceControls', () => () => <div>fault-controls</div>);
jest.mock('./components/PartitionLeadership', () => () => <div>partition-table</div>);

beforeEach(() => {
  jest.clearAllMocks();
  jest.spyOn(console, 'error').mockImplementation(() => {});
});

afterEach(() => {
  console.error.mockRestore();
});

it('shows the cumulative event stats from the backend', async () => {
  axios.get.mockResolvedValue({
    data: { success: true, stats: { total_events: 1234, user_registrations: 56, content_interactions: 789 } },
  });
  render(<App />);

  await waitFor(() => expect(screen.getByTestId('total-events')).toHaveTextContent('1234'));
  expect(screen.getByTestId('user-registrations')).toHaveTextContent('56');
  expect(screen.getByTestId('content-interactions')).toHaveTextContent('789');
  expect(axios.get).toHaveBeenCalledWith(`${API_BASE}/events/stats`);
});

it('renders all four cluster panels', async () => {
  axios.get.mockResolvedValue({ data: { success: true, stats: {} } });
  render(<App />);
  for (const text of ['broker-grid', 'consumer-chart', 'fault-controls', 'partition-table']) {
    expect(screen.getByText(text)).toBeInTheDocument();
  }
});

it('shows zeros before the first response arrives', () => {
  axios.get.mockReturnValue(new Promise(() => {}));
  render(<App />);
  expect(screen.getByTestId('total-events')).toHaveTextContent('0');
});

it('tells the user when the backend is unreachable and recovers when it returns', async () => {
  axios.get.mockRejectedValueOnce(new Error('Network Error'));
  axios.get.mockResolvedValue({
    data: { success: true, stats: { total_events: 5, user_registrations: 1, content_interactions: 2 } },
  });
  jest.useFakeTimers();
  render(<App />);

  expect(await screen.findByRole('alert')).toHaveTextContent('Cannot reach the backend');

  jest.advanceTimersByTime(2000);
  await waitFor(() => expect(screen.getByTestId('total-events')).toHaveTextContent('5'));
  expect(screen.queryByRole('alert')).toBeNull();
  jest.useRealTimers();
});

it('polls on an interval and stops polling after unmount', () => {
  jest.useFakeTimers();
  axios.get.mockResolvedValue({ data: { success: true, stats: {} } });
  const { unmount } = render(<App />);
  expect(axios.get).toHaveBeenCalledTimes(1);
  jest.advanceTimersByTime(2000);
  expect(axios.get).toHaveBeenCalledTimes(2);
  unmount();
  jest.advanceTimersByTime(10000);
  expect(axios.get).toHaveBeenCalledTimes(2);
  jest.useRealTimers();
});
