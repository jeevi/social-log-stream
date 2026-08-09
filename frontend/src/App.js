import React, { useState, useEffect } from 'react';
import axios from 'axios';
import './App.css';
import BrokerStatusGrid from './components/BrokerStatusGrid';
import ConsumerLoadChart from './components/ConsumerLoadChart';
import FaultToleranceControls from './components/FaultToleranceControls';
import PartitionLeadership from './components/PartitionLeadership';

function App() {
  const [events, setEvents] = useState([]);
  const [stats, setStats] = useState({
    totalEvents: 0,
    userRegistrations: 0,
    contentInteractions: 0
  });

  useEffect(() => {
    fetchEvents();
    const interval = setInterval(fetchEvents, 2000);
    return () => clearInterval(interval);
  }, []);

  const fetchEvents = async () => {
    try {
      const response = await axios.get('http://localhost:8000/events/recent');
      if (response.data.success) {
        const eventList = response.data.events;
        setEvents(eventList);
        
        const userRegs = eventList.filter(e => e.event_type === 'user_registration').length;
        const interactions = eventList.filter(e => 
          ['content_like', 'content_comment', 'content_share'].includes(e.event_type)
        ).length;
        
        setStats({
          totalEvents: eventList.length,
          userRegistrations: userRegs,
          contentInteractions: interactions
        });
      }
    } catch (error) {
      console.error('Error fetching events:', error);
    }
  };

  return (
    <div className="App">
      <header>
        <h1>StreamSocial Event Dashboard</h1>
        <p>Real-time Event-Driven Architecture in Action</p>
      </header>
      
      <div className="stats-grid">
        <div className="stat-card">
          <h3>Total Events</h3>
          <div className="stat-number">{stats.totalEvents}</div>
        </div>
        <div className="stat-card">
          <h3>User Registrations</h3>
          <div className="stat-number">{stats.userRegistrations}</div>
        </div>
        <div className="stat-card">
          <h3>Content Interactions</h3>
          <div className="stat-number">{stats.contentInteractions}</div>
        </div>
      </div>

      <div className="cluster-grid">
        <BrokerStatusGrid />
        <ConsumerLoadChart />
        <FaultToleranceControls />
        <PartitionLeadership />
      </div>
    </div>
  );
}

export default App;