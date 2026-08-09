import React, { useState, useEffect } from 'react';
import axios from 'axios';

function BrokerStatusGrid() {
  const [brokers, setBrokers] = useState([]);

  useEffect(() => {
    const fetchBrokers = async () => {
      try {
        const response = await axios.get('http://localhost:8000/cluster/brokers');
        setBrokers(response.data.brokers);
      } catch (error) {
        console.error('Error fetching broker status:', error);
      }
    };
    fetchBrokers();
    const interval = setInterval(fetchBrokers, 3000);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="panel">
      <h2>Broker status</h2>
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
