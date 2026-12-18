import React from 'react';
import Tabs from '@theme/Tabs';
import facts from './strata-facts.json';
import { checkTabs } from './lookup.mjs';

/** One tab per topic of the app, in its order, opened by ?topic=<slug>. The build fails when the tabs and the topics differ. */
export default function TopicTabs({ children }) {
  const items = React.Children.toArray(children).filter(React.isValidElement);
  checkTabs(facts, items.map((c) => ({ value: c.props.value, label: c.props.label })));
  return (
    <div data-strata-tabs>
      <Tabs queryString="topic">{items}</Tabs>
    </div>
  );
}
