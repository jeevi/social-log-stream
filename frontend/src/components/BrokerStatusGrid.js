import React, { useState, useEffect } from 'react';
import axios from 'axios';
import { API_BASE, CLUSTER_POLL_MS } from '../api';

function BrokerStatusGrid() {
  const [brokers, setBrokers] = useState([]);
  const [error, setError] = useState('');

  useEffect(() => {
    const fetchBrokers = async () => {
      try {
        const response = await axios.get(`${API_BASE}/cluster/brokers`);
        setBrokers(response.data.brokers);
        setError('');
      } catch (err) {
        console.error('Error fetching broker status:', err);
        setError('Broker status unavailable');
      }
    };
    fetchBrokers();
    const interval = setInterval(fetchBrokers, CLUSTER_POLL_MS);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="panel">
      <h2>Broker status</h2>
      {error && <div className="fault-message">{error}</div>}
      <div className="broker-grid">
        {brokers.map((broker) => (
          <div key={broker.id} className={`broker-card broker-${broker.status}`}>
            <div className="broker-card-header">
              <span className="broker-name">Broker {broker.id}</span>
              <span className={`status-dot status-${broker.status}`} />
            </div>
            <div className="broker-address">{broker.host}:{broker.port}</div>
            <div className="broker-status-label">{broker.status}</div>
          </div>
        ))}
      </div>
    </div>
  );
}

export default BrokerStatusGrid;
