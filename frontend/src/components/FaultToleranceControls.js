import React, { useState, useEffect } from 'react';
import axios from 'axios';
import { API_BASE, CLUSTER_POLL_MS } from '../api';

function FaultToleranceControls() {
  const [brokers, setBrokers] = useState([]);
  const [message, setMessage] = useState('');
  const [busy, setBusy] = useState(false);

  const fetchBrokers = async () => {
    try {
      const response = await axios.get(`${API_BASE}/cluster/brokers`);
      setBrokers(response.data.brokers);
    } catch (error) {
      console.error('Error fetching brokers:', error);
    }
  };

  useEffect(() => {
    fetchBrokers();
    const interval = setInterval(fetchBrokers, CLUSTER_POLL_MS);
    return () => clearInterval(interval);
  }, []);

  const runAction = async (request) => {
    setBusy(true);
    setMessage('');
    try {
      const response = await request();
      setMessage(response.data.message);
    } catch (error) {
      setMessage('Action failed: ' + (error.response?.data?.message || error.message));
    } finally {
      setBusy(false);
      fetchBrokers();
    }
  };

  const simulateFailure = () =>
    runAction(() => axios.post(`${API_BASE}/cluster/simulate-failure`));

  const stopBroker = (id) =>
    runAction(() => axios.post(`${API_BASE}/cluster/broker/${id}/stop`));

  const startBroker = (id) =>
    runAction(() => axios.post(`${API_BASE}/cluster/broker/${id}/start`));

  return (
    <div className="panel">
      <h2>Fault tolerance controls</h2>
      <button className="btn btn-danger" onClick={simulateFailure} disabled={busy}>
        Simulate random broker failure
      </button>

      <div className="broker-controls">
        {brokers.map((broker) => (
          <div key={broker.id} className="broker-control-row">
            <span>Broker {broker.id} ({broker.status})</span>
            <div className="broker-control-buttons">
              <button
                className="btn btn-small"
                onClick={() => stopBroker(broker.id)}
                disabled={busy || broker.status === 'down'}
              >
                Stop
              </button>
              <button
                className="btn btn-small btn-primary"
                onClick={() => startBroker(broker.id)}
                disabled={busy || broker.status === 'up'}
              >
                Restart
              </button>
            </div>
          </div>
        ))}
      </div>

      {message && <div className="fault-message">{message}</div>}
    </div>
  );
}

export default FaultToleranceControls;
